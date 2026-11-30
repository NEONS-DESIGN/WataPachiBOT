//! 断片の目録 (`HlsIndex`) の組み立て。
//!
//! - 初期化の断片は全体を、各断片は先頭の `header_bytes` を Range で取る (並列の数は `index_concurrency`)
//! - 各断片の大きさは `Content-Range` の全長から得る
//! - 先頭の取得で `mdat` の見出しに届かなければ、その断片だけ足りない分を取り直す
//! - 組み直した見出し (`ftyp` + `moov` + `mdat` の見出し) と、各断片の中身の位置を持つ
//! - 全体を `index_timeout_secs` で包む

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use reqwest::header::{CONTENT_RANGE, RANGE};
use reqwest::StatusCode;
use url::Url;

use super::playlist::{read_body_limited, HlsPlaylist, PlaylistSegment};
use super::remux::{
	parse_fragment, parse_init, remux_head, FragmentError, FragmentInfo, InitInfo,
	MAX_TOTAL_SAMPLES, TOO_MANY_TOTAL_SAMPLES,
};
use super::{HlsError, RedactedUrl};
use crate::audio::ranged;
use crate::config::SoundCloudConfig;

/// 初期化の断片の大きさの上限 (バイト)。
/// - 実物は 1KiB 前後。外から来るため、大きな応答を読み切らないよう抑える
const MAX_INIT_BYTES: usize = 1024 * 1024;
/// 断片の `mdat` の見出しまでとして読む大きさの上限 (バイト)。
/// - 実物は最大 1,900 バイト。配信元の言う全長によらず、これを超える見出しは読まずに断る
const MAX_FRAGMENT_HEADER_BYTES: u64 = 1024 * 1024;
/// 断片の URL の問い合わせのうち、署名の期限 (UNIX 時刻の秒) を持つ名前。
const EXPIRES_QUERY: &str = "expires";

/// 目録の断片 1 件。
///
/// - 作れるのは `build_index` だけ。URL は許可のホストのもの (`HlsPlaylist` から写す) に限られる
/// - `Debug` は URL の問い合わせ (署名) を伏せる
#[derive(Clone, PartialEq, Eq)]
pub struct IndexedSegment {
	/// 断片の URL (署名を含む。ログに出さない)
	url: Url,
	/// 断片のファイルの全長 (`Content-Range` の全長)
	file_len: u64,
	/// 断片のファイルの中の中身 (`mdat` の中身) の位置
	payload_start: u64,
	/// 中身の大きさ
	payload_len: u64,
	/// 仮想のファイル (見出し + 各断片の中身) の中の中身の位置
	virtual_offset: u64,
	/// `EXTINF` の長さ
	duration: Duration,
}

impl IndexedSegment {
	/// 断片の URL (署名を含む。ログに出さない)。
	///
	/// # 呼び出し例
	/// `let url = segment.url();`
	pub fn url(&self) -> &Url {
		&self.url
	}

	/// 断片のファイルの全長 (`Content-Range` の全長)。
	///
	/// # 呼び出し例
	/// `if total != segment.file_len() { /* 失敗 */ }`
	pub fn file_len(&self) -> u64 {
		self.file_len
	}

	/// 断片のファイルの中の中身 (`mdat` の中身) の開始の位置。
	///
	/// # 呼び出し例
	/// `let file_start = segment.payload_start() + offset;`
	pub fn payload_start(&self) -> u64 {
		self.payload_start
	}

	/// 中身の大きさ。
	///
	/// # 呼び出し例
	/// `let end = segment.virtual_offset() + segment.payload_len();`
	pub fn payload_len(&self) -> u64 {
		self.payload_len
	}

	/// 仮想のファイル (見出し + 各断片の中身) の中の中身の開始の位置。
	///
	/// # 呼び出し例
	/// `let offset = pos - segment.virtual_offset();`
	pub fn virtual_offset(&self) -> u64 {
		self.virtual_offset
	}

	/// `EXTINF` の長さ。
	///
	/// # 呼び出し例
	/// `let secs = segment.duration().as_secs_f64();`
	pub fn duration(&self) -> Duration {
		self.duration
	}
}

/// 断片の目録。1 つの断片化していない MP4 を見せるための情報。
///
/// - 仮想のファイルの並びは `head`、断片 0 の中身、断片 1 の中身、…
/// - 作れるのは `build_index` だけ。断片の URL は許可のホストのものに限られる
///   (手で組んだ目録から許可の外へ要求を送らせないため、欄は読み取りの口だけを開ける)
/// - `Debug` は見出しを大きさだけにし、URL の問い合わせ (署名) を伏せる
#[derive(Clone, PartialEq, Eq)]
pub struct HlsIndex {
	/// 組み直した `ftyp` + `moov` + `mdat` の見出し (16 バイト)
	head: Bytes,
	/// 断片 (一覧の順)
	segments: Vec<IndexedSegment>,
	/// 仮想のファイルの全長 (`head.len()` と全断片の中身の大きさの合計)
	total_len: u64,
	/// 断片の URL の `expires` の一番早い値 (UNIX 時刻の秒)。どの URL にも無ければ None
	expires_at: Option<i64>,
}

impl HlsIndex {
	/// 組み直した `ftyp` + `moov` + `mdat` の見出し (仮想のファイルの先頭)。
	///
	/// # 呼び出し例
	/// `let head_len = index.head().len() as u64;`
	pub fn head(&self) -> &Bytes {
		&self.head
	}

	/// 断片 (一覧の順)。
	///
	/// # 呼び出し例
	/// `let count = index.segments().len();`
	pub fn segments(&self) -> &[IndexedSegment] {
		&self.segments
	}

	/// 仮想のファイルの全長。
	///
	/// # 呼び出し例
	/// `let len = index.total_len();`
	pub fn total_len(&self) -> u64 {
		self.total_len
	}

	/// 断片の URL の `expires` の一番早い値 (UNIX 時刻の秒)。どの URL にも無ければ None。
	///
	/// # 呼び出し例
	/// `let expires = index.expires_at();`
	pub fn expires_at(&self) -> Option<i64> {
		self.expires_at
	}
}

impl fmt::Debug for IndexedSegment {
	/// URL を問い合わせの無い形にして書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("IndexedSegment")
			.field("url", &RedactedUrl(&self.url))
			.field("file_len", &self.file_len)
			.field("payload_start", &self.payload_start)
			.field("payload_len", &self.payload_len)
			.field("virtual_offset", &self.virtual_offset)
			.field("duration", &self.duration)
			.finish()
	}
}

impl fmt::Debug for HlsIndex {
	/// 見出しは大きさだけを書き、断片は URL を伏せて書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("HlsIndex")
			.field("head_len", &self.head.len())
			.field("segments", &self.segments)
			.field("total_len", &self.total_len)
			.field("expires_at", &self.expires_at)
			.finish()
	}
}

/// 断片 1 つの先頭を取った結果。
struct FetchedFragment {
	info: FragmentInfo,
	file_len: u64,
}

/// 一覧から目録を作る。
///
/// - `HlsPlaylist` は `parse_playlist` (と `fetch_playlist`) でしか作れず、中の URL は許可のホストのものに限られる。
///   そのためここでは URL のホストを確かめ直さない
/// - 渡す `client` は転送をたどらない設定 (`redirect::Policy::none()`) にする。3xx は `HlsError::Http` になる。
///   転送をたどる client で応答の URL が変わったときも `HostNotAllowed` で断る
/// - 初期化の断片を取った後、各断片の先頭を `index_concurrency` 並列で取る。1 つでも失敗したら全体を失敗にする
/// - 全体を `index_timeout_secs` で包む
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `playlist`: 読み取った一覧
/// - `config`: `header_bytes`・`index_concurrency`・`index_timeout_secs` を使う
///
/// # 戻り値
/// 断片の目録
///
/// # エラー
/// - `Timeout`: `index_timeout_secs` を過ぎた
/// - `Http`: 初期化の断片が 200 以外、断片が 206 以外の失敗の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `HostNotAllowed`: 転送された
/// - `UnexpectedShape`: 初期化の断片や断片が想定の形から外れた、Range に応じない、`Content-Range` が読めない、
///   断片の全長が取り直しで変わった、全断片のサンプルの数の合計が `MAX_TOTAL_SAMPLES` を超えた
///
/// # 呼び出し例
/// ```ignore
/// let index = build_index(&client, playlist, &config.soundcloud).await?;
/// ```
pub async fn build_index(
	client: &reqwest::Client,
	playlist: HlsPlaylist,
	config: &SoundCloudConfig,
) -> Result<HlsIndex, HlsError> {
	let limit = Duration::from_secs(config.index_timeout_secs);
	tokio::time::timeout(limit, build_index_inner(client, playlist, config))
		.await
		.map_err(|_| HlsError::Timeout)?
}

/// `build_index` の本体 (上限時間の外側を除く)。
///
/// # エラー
/// `build_index` と同じ (`Timeout` を除く)。
///
/// # 呼び出し例
/// `let index = build_index_inner(client, playlist, config).await?;`
async fn build_index_inner(
	client: &reqwest::Client,
	playlist: HlsPlaylist,
	config: &SoundCloudConfig,
) -> Result<HlsIndex, HlsError> {
	let init_bytes = fetch_init(client, playlist.init_url()).await?;
	let init = parse_init(&init_bytes)?;
	let header_bytes = config.header_bytes as usize;
	let concurrency = config.index_concurrency.max(1) as usize;
	let mut fetched: Vec<Option<FetchedFragment>> = Vec::new();
	fetched.resize_with(playlist.segments().len(), || None);
	let segments = playlist.segments();
	let init = &init;
	// 閉包の引数を番号 (借用でない型) にする。借用を引数に取る閉包は、呼び出し側の async_trait の
	// Send の判定で寿命の一般化が通らないため
	let mut total_samples = 0usize;
	let mut results = stream::iter(0..segments.len())
		.map(|index| async move {
			let segment = segments
				.get(index)
				.ok_or(HlsError::UnexpectedShape("fragment missing"))?;
			fetch_fragment(client, segment.url(), init, header_bytes)
				.await
				.map(|fragment| (index, fragment))
		})
		.buffer_unordered(concurrency);
	while let Some(result) = results.next().await {
		let (index, fragment) = result?;
		// 届くたびに合計を確かめ、超えたら残りの取得を待たずに断る (表の確保を合計の上限までに抑える)
		total_samples = total_samples.saturating_add(fragment.info.sample_sizes.len());
		if total_samples > MAX_TOTAL_SAMPLES {
			return Err(HlsError::UnexpectedShape(TOO_MANY_TOTAL_SAMPLES));
		}
		if let Some(slot) = fetched.get_mut(index) {
			*slot = Some(fragment);
		}
	}
	drop(results);
	let (infos, file_lens): (Vec<FragmentInfo>, Vec<u64>) = fetched
		.into_iter()
		.map(|slot| slot.map(|fragment| (fragment.info, fragment.file_len)))
		.collect::<Option<Vec<_>>>()
		.ok_or(HlsError::UnexpectedShape("fragment missing"))?
		.into_iter()
		.unzip();
	assemble(init, playlist.into_segments(), &infos, &file_lens)
}

/// 取った断片から見出しを組み、目録にまとめる。
///
/// # 引数
/// - `init`: 初期化の断片から読んだ情報
/// - `segments`: 一覧の断片
/// - `infos`: 各断片の先頭から読んだ情報 (順は `segments` と同じ)
/// - `file_lens`: 各断片のファイルの全長 (順は `segments` と同じ)
///
/// # 戻り値
/// 断片の目録
///
/// # エラー
/// 見出しを組めないとき `UnexpectedShape`。
///
/// # 呼び出し例
/// `let index = assemble(&init, playlist.into_segments(), &infos, &file_lens)?;`
fn assemble(
	init: &InitInfo,
	segments: Vec<PlaylistSegment>,
	infos: &[FragmentInfo],
	file_lens: &[u64],
) -> Result<HlsIndex, HlsError> {
	let head = remux_head(init, infos)?;
	let mut offset = head.len() as u64;
	let mut indexed = Vec::with_capacity(segments.len());
	let mut expires_at: Option<i64> = None;
	for ((segment, info), &file_len) in segments.into_iter().zip(infos).zip(file_lens) {
		let (url, duration) = segment.into_parts();
		if let Some(expires) = expires_of(&url) {
			expires_at = Some(expires_at.map_or(expires, |current| current.min(expires)));
		}
		indexed.push(IndexedSegment {
			url,
			file_len,
			payload_start: info.payload_start,
			payload_len: info.payload_len,
			virtual_offset: offset,
			duration,
		});
		offset = offset
			.checked_add(info.payload_len)
			.ok_or(HlsError::UnexpectedShape("payload too large"))?;
	}
	Ok(HlsIndex {
		head,
		segments: indexed,
		total_len: offset,
		expires_at,
	})
}

/// URL の問い合わせの `expires` を読む。
///
/// # 引数
/// - `url`: 断片の URL
///
/// # 戻り値
/// UNIX 時刻の秒。無い、または数でなければ None
///
/// # 呼び出し例
/// `let expires = expires_of(&url);`
pub(crate) fn expires_of(url: &Url) -> Option<i64> {
	url.query_pairs()
		.find(|(name, _)| name == EXPIRES_QUERY)
		.and_then(|(_, value)| value.parse().ok())
}

/// 初期化の断片の全体を取る。
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 初期化の断片の URL
///
/// # 戻り値
/// 初期化の断片の全体
///
/// # エラー
/// `Http` (200 以外)、`Transport`、`HostNotAllowed` (転送された)、`UnexpectedShape` (大きすぎる)。
///
/// # 呼び出し例
/// `let init = fetch_init(client, playlist.init_url()).await?;`
async fn fetch_init(client: &reqwest::Client, url: &Url) -> Result<Vec<u8>, HlsError> {
	let response = client
		.get(url.clone())
		.send()
		.await
		.map_err(HlsError::transport)?;
	check_not_redirected(&response, url)?;
	if response.status() != StatusCode::OK {
		return Err(HlsError::Http(response.status()));
	}
	read_body_limited(response, MAX_INIT_BYTES).await
}

/// 断片の先頭を取り、`mdat` の見出しまで読めるまで足りない分を取り直す。
///
/// - 取り直しは、要るバイト数と今の大きさの 2 倍の大きい方まで (取り直しの回数を抑えるため)。
///   上限は断片の全長と `MAX_FRAGMENT_HEADER_BYTES` の小さい方
/// - 中身 (`mdat` の中身) は断片のファイルの終わりまでちょうど続くものだけを受ける。
///   後ろに別の `moof`・`mdat` などがあると、その分の音が目録から落ちるため断る
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 断片の URL
/// - `init`: 初期化の断片から読んだ情報
/// - `header_bytes`: 最初に取る大きさ
///
/// # 戻り値
/// 断片の情報と全長
///
/// # エラー
/// `fetch_range` の失敗。断片が想定の形から外れた、見出しが断片の全長か上限を超える、
/// 中身が断片の外に出る、中身の後ろにデータがあるときは `UnexpectedShape`。
///
/// # 呼び出し例
/// `let fragment = fetch_fragment(client, &url, &init, 4096).await?;`
async fn fetch_fragment(
	client: &reqwest::Client,
	url: &Url,
	init: &InitInfo,
	header_bytes: usize,
) -> Result<FetchedFragment, HlsError> {
	let first_len = header_bytes.max(1) as u64;
	let (mut head, file_len) = fetch_range(client, url, 0, first_len, None).await?;
	loop {
		match parse_fragment(&head, init) {
			Ok(info) => {
				let payload_end = info
					.payload_start
					.checked_add(info.payload_len)
					.ok_or(HlsError::UnexpectedShape("payload too large"))?;
				if payload_end > file_len {
					return Err(HlsError::UnexpectedShape("payload beyond fragment"));
				}
				if payload_end != file_len {
					return Err(HlsError::UnexpectedShape("trailing data after mdat"));
				}
				return Ok(FetchedFragment { info, file_len });
			}
			Err(FragmentError::Unexpected(reason)) => {
				return Err(HlsError::UnexpectedShape(reason))
			}
			Err(FragmentError::NeedMore(need)) => {
				let have = head.len() as u64;
				let need = need as u64;
				if need > file_len || have >= file_len {
					return Err(HlsError::UnexpectedShape("fragment header beyond file"));
				}
				if need > MAX_FRAGMENT_HEADER_BYTES {
					return Err(HlsError::UnexpectedShape("fragment header too large"));
				}
				let target = need
					.max(have.saturating_mul(2))
					.min(file_len)
					.min(MAX_FRAGMENT_HEADER_BYTES);
				let (more, _) =
					fetch_range(client, url, have, target - have, Some(file_len)).await?;
				head.extend_from_slice(&more);
			}
		}
	}
}

/// 断片の `start` から `len` バイトを Range で取る。
///
/// - 応答は 206 で、`Content-Range` の開始が `start` と一致し、本文が範囲の大きさと一致するものだけを受ける
/// - 範囲が全長を超えるときは、配信元が切り詰めた範囲を受ける
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 断片の URL
/// - `start`: 開始の位置
/// - `len`: 取る大きさ (1 以上)
/// - `expected_total`: 前に得た全長。違えば失敗にする
///
/// # 戻り値
/// (本文, 全長)
///
/// # エラー
/// - `Http`: 206 以外の失敗の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `HostNotAllowed`: 転送された
/// - `UnexpectedShape`: 200 (Range を無視)、`Content-Range` が読めない・範囲が違う、全長が変わった、本文の大きさが違う
///
/// # 呼び出し例
/// `let (bytes, total) = fetch_range(client, &url, 0, 4096, None).await?;`
async fn fetch_range(
	client: &reqwest::Client,
	url: &Url,
	start: u64,
	len: u64,
	expected_total: Option<u64>,
) -> Result<(Vec<u8>, u64), HlsError> {
	let end = start + len.max(1) - 1;
	let response = client
		.get(url.clone())
		.header(RANGE, format!("bytes={start}-{end}"))
		.send()
		.await
		.map_err(HlsError::transport)?;
	check_not_redirected(&response, url)?;
	let status = response.status();
	if status != StatusCode::PARTIAL_CONTENT {
		return Err(if status.is_success() {
			HlsError::UnexpectedShape("range not honored")
		} else {
			HlsError::Http(status)
		});
	}
	let (range_start, range_end, total) = response
		.headers()
		.get(CONTENT_RANGE)
		.and_then(|value| value.to_str().ok())
		.and_then(parse_content_range)
		.ok_or(HlsError::UnexpectedShape("invalid Content-Range"))?;
	if range_start != start || range_end > end || range_end >= total {
		return Err(HlsError::UnexpectedShape("unexpected Content-Range"));
	}
	if expected_total.is_some_and(|expected| expected != total) {
		return Err(HlsError::UnexpectedShape("fragment length changed"));
	}
	let expected_len = range_end - range_start + 1;
	let body = read_body_limited(
		response,
		usize::try_from(expected_len).map_err(|_| HlsError::UnexpectedShape("range too large"))?,
	)
	.await?;
	if body.len() as u64 != expected_len {
		return Err(HlsError::UnexpectedShape(
			"body length differs from Content-Range",
		));
	}
	Ok((body, total))
}

/// 応答の URL が要求の URL と同じか確かめる (転送をたどる client が渡されたときの守り)。
///
/// # 引数
/// - `response`: 応答
/// - `url`: 要求の URL
///
/// # エラー
/// 違えば `HostNotAllowed`。
///
/// # 呼び出し例
/// `check_not_redirected(&response, url)?;`
fn check_not_redirected(response: &reqwest::Response, url: &Url) -> Result<(), HlsError> {
	if response.url() == url {
		Ok(())
	} else {
		Err(HlsError::HostNotAllowed)
	}
}

/// `Content-Range: bytes a-b/total` を読む。
///
/// # 引数
/// - `value`: ヘッダーの値
///
/// # 戻り値
/// (開始, 終了 (含む), 全長)。全長が `*` や読めない形なら None
///
/// - 断片は全長で位置を決めるため、全長の分からない形 (`*`) は受けない
///
/// # 呼び出し例
/// `assert_eq!(parse_content_range("bytes 0-9/100"), Some((0, 9, 100)));`
pub(crate) fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
	let (start, end, total) = ranged::parse_content_range(value)?;
	Some((start, end, total?))
}

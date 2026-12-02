//! 断片の目録 (`HlsIndex`) の組み立て。
//!
//! - 初期化の断片は全体を、各断片は先頭の `header_bytes` を Range で取る (並列の数は `index_concurrency`)
//! - 各断片の大きさは `Content-Range` の全長から得る
//! - 先頭の取得で `mdat` の見出しに届かなければ、その断片だけ足りない分を取り直す
//! - 組み直した見出し (`ftyp` + `moov` + `mdat` の見出し) と、各断片の中身の位置を持つ
//! - 全体を `index_timeout_secs` で包む
//! - 暗号化した一覧 (ニコニコ動画) では、各断片の先頭を 16 の倍数の区切りで取って先頭から解き直して読む。
//!   Range を無視して 200 で全体を返す配信元では、本文を上限まで読み切る (接続を使い回すため)

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use reqwest::header::{HeaderValue, CONTENT_RANGE, RANGE};
use reqwest::StatusCode;
use serde::Deserialize;
use url::Url;

use super::crypto::{SegmentCipher, AES_BLOCK_BYTES};
use super::playlist::{read_body_limited, HlsPlaylist, PlaylistSegment};
use super::remux::{
	parse_fragment, parse_fragment_parts, parse_init, remux_head, FragmentError, FragmentInfo,
	InitInfo, PayloadPart, MAX_TOTAL_SAMPLES, TOO_MANY_TOTAL_SAMPLES,
};
use super::{cookie_header, with_cookie, HlsError, RedactedUrl};
use crate::audio::ranged;
use crate::config::HlsSourceConfig;

/// 初期化の断片の大きさの上限 (バイト)。
/// - 実物は 1KiB 前後。外から来るため、大きな応答を読み切らないよう抑える
const MAX_INIT_BYTES: usize = 1024 * 1024;
/// 断片の `mdat` の見出しまでとして読む大きさの上限 (バイト)。
/// - 実物は最大 1,900 バイト。配信元の言う全長によらず、これを超える見出しは読まずに断る
const MAX_FRAGMENT_HEADER_BYTES: u64 = 1024 * 1024;
/// Range を無視して 200 で全体を返す配信元から読み切る、暗号化した断片の大きさの上限 (バイト)。
/// - 実物は 70〜130KB。外から来るため、大きな応答を読み切らないよう抑える
const MAX_ENCRYPTED_SEGMENT_BYTES: usize = 8 * 1024 * 1024;
/// 断片の URL の問い合わせのうち、署名の期限 (UNIX 時刻の秒) を持つ名前。
const EXPIRES_QUERY: &str = "expires";
/// 断片の URL の問い合わせのうち、CloudFront の方針 (base64 の JSON) を持つ名前。
const POLICY_QUERY: &str = "Policy";
/// CloudFront の URL 向けの base64 で、標準の base64 の文字に置き換える組 (`-`→`+`、`_`→`=`、`~`→`/`)。
const POLICY_BASE64_REPLACEMENTS: [(char, char); 3] = [('-', '+'), ('_', '='), ('~', '/')];
/// AES の区切りの大きさ (`u64` で計算するための写し)。
const BLOCK_LEN: u64 = AES_BLOCK_BYTES as u64;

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
	/// 中身の部分 (組ごとの `mdat` の中身)。組が複数あるのは暗号化した断片だけ
	parts: Vec<PayloadPart>,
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

	/// 断片のファイルの中の中身 (最初の `mdat` の中身) の開始の位置。
	///
	/// - 組が複数ある断片 (暗号化した断片だけ) では、中身は `parts` をつないだもの。
	///   中身の中の位置 `offset` は `payload_start() + offset` の形で受け渡す (ファイルの中の位置とは限らない)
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

	/// 中身の部分 (組ごとの `mdat` の中身)。組が 1 つなら 1 件。
	///
	/// # 呼び出し例
	/// `let multi = segment.parts().len() > 1;`
	pub fn parts(&self) -> &[PayloadPart] {
		&self.parts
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
	/// 断片の URL の期限 (`expires` か `Policy` の `DateLessThan`) の一番早い値 (UNIX 時刻の秒)。
	/// どの URL にも無ければ None
	expires_at: Option<i64>,
	/// 暗号化した断片の復号の器。暗号化の無い一覧では None
	cipher: Option<Arc<SegmentCipher>>,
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

	/// 断片の URL の期限 (`expires` か `Policy` の `DateLessThan`) の一番早い値 (UNIX 時刻の秒)。
	/// どの URL にも無ければ None。
	///
	/// # 呼び出し例
	/// `let expires = index.expires_at();`
	pub fn expires_at(&self) -> Option<i64> {
		self.expires_at
	}

	/// 暗号化した断片の復号の器。暗号化の無い一覧では None。
	///
	/// # 呼び出し例
	/// `if let Some(cipher) = index.cipher() { let plain = cipher.decrypt_whole(i, &body)?; }`
	pub fn cipher(&self) -> Option<&Arc<SegmentCipher>> {
		self.cipher.as_ref()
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
			.field("parts", &self.parts)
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
			.field("encrypted", &self.cipher.is_some())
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
/// - `cipher` があれば (暗号化した一覧)、各断片の先頭を 16 の倍数の区切りで取って解いてから読む。
///   鍵は呼び出し側が 1 回だけ取って渡す (1 回しか使えない鍵の URL があるため、ここでは取らない)
/// - `cookie` があれば、初期化の断片と断片の要求に `Cookie` の見出しを付ける
/// - 全体を `index_timeout_secs` で包む
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `playlist`: 読み取った一覧
/// - `config`: `header_bytes`・`index_concurrency`・`index_timeout_secs` を使う
/// - `cipher`: 暗号化した断片の復号の器。暗号化の無い一覧 (SoundCloud) は None
/// - `cookie`: `Cookie` の見出しの値 (ログに出さない)。SoundCloud は None
///
/// # 戻り値
/// 断片の目録 (`cipher` を持つ)
///
/// # エラー
/// - `Timeout`: `index_timeout_secs` を過ぎた
/// - `Http`: 初期化の断片が 200 以外、断片が 206 (暗号化した一覧では 206 か 200) 以外の失敗の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `HostNotAllowed`: 転送された
/// - `UnexpectedShape`: 初期化の断片や断片が想定の形から外れた、Range に応じない (暗号化の無い一覧)、
///   `Content-Range` が読めない、200 の本文が上限を超えた・`Content-Length` と違う、暗号文が 16 の倍数でない、
///   断片の全長が取り直しで変わった、全断片のサンプルの数の合計が `MAX_TOTAL_SAMPLES` を超えた、
///   `cookie` が見出しの値として使えない、一覧の鍵の有無と `cipher` の有無が合わない (要求を送る前に断る)
///
/// # 呼び出し例
/// ```ignore
/// let index = build_index(&client, playlist, &HlsSourceConfig::from(&config.soundcloud), None, None).await?;
/// ```
pub async fn build_index(
	client: &reqwest::Client,
	playlist: HlsPlaylist,
	config: &HlsSourceConfig,
	cipher: Option<SegmentCipher>,
	cookie: Option<&str>,
) -> Result<HlsIndex, HlsError> {
	if playlist.key().is_some() != cipher.is_some() {
		return Err(HlsError::UnexpectedShape(
			"playlist encryption and cipher disagree",
		));
	}
	let limit = Duration::from_secs(config.index_timeout_secs);
	let cookie = cookie_header(cookie)?;
	tokio::time::timeout(
		limit,
		build_index_inner(client, playlist, config, cipher, cookie),
	)
	.await
	.map_err(|_| HlsError::Timeout)?
}

/// `build_index` の本体 (上限時間の外側を除く)。
///
/// # エラー
/// `build_index` と同じ (`Timeout` を除く)。
///
/// # 呼び出し例
/// `let index = build_index_inner(client, playlist, config, cipher, cookie).await?;`
async fn build_index_inner(
	client: &reqwest::Client,
	playlist: HlsPlaylist,
	config: &HlsSourceConfig,
	cipher: Option<SegmentCipher>,
	cookie: Option<HeaderValue>,
) -> Result<HlsIndex, HlsError> {
	let cookie = cookie.as_ref();
	let init_bytes = fetch_init(client, playlist.init_url(), cookie).await?;
	let init = parse_init(&init_bytes)?;
	let header_bytes = config.header_bytes as usize;
	let concurrency = config.index_concurrency.max(1) as usize;
	let mut fetched: Vec<Option<FetchedFragment>> = Vec::new();
	fetched.resize_with(playlist.segments().len(), || None);
	let segments = playlist.segments();
	let init = &init;
	let cipher_ref = cipher.as_ref();
	// 閉包の引数を番号 (借用でない型) にする。借用を引数に取る閉包は、呼び出し側の async_trait の
	// Send の判定で寿命の一般化が通らないため
	let mut total_samples = 0usize;
	let mut results = stream::iter(0..segments.len())
		.map(|index| async move {
			let segment = segments
				.get(index)
				.ok_or(HlsError::UnexpectedShape("fragment missing"))?;
			let request = FragmentRequest {
				client,
				url: segment.url(),
				cookie,
			};
			let fetched = match cipher_ref {
				Some(cipher) => {
					fetch_encrypted_fragment(&request, init, header_bytes, cipher, index).await
				}
				None => fetch_fragment(&request, init, header_bytes).await,
			};
			fetched.map(|fragment| (index, fragment))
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
	let mut index = assemble(init, playlist.into_segments(), &infos, &file_lens)?;
	index.cipher = cipher.map(Arc::new);
	Ok(index)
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
/// 断片の目録 (復号の器は持たない。呼び出し側が入れる)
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
			parts: info.parts.clone(),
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
		cipher: None,
	})
}

/// CloudFront の方針の JSON のうち、期限を読むのに要る部分。
#[derive(Deserialize)]
struct CloudFrontPolicy {
	#[serde(rename = "Statement")]
	statement: Vec<PolicyStatement>,
}

/// 方針の 1 項目。
#[derive(Deserialize)]
struct PolicyStatement {
	#[serde(rename = "Condition")]
	condition: PolicyCondition,
}

/// 方針の条件。
#[derive(Deserialize)]
struct PolicyCondition {
	#[serde(rename = "DateLessThan")]
	date_less_than: PolicyDate,
}

/// 方針の時刻。
#[derive(Deserialize)]
struct PolicyDate {
	#[serde(rename = "AWS:EpochTime")]
	epoch_time: i64,
}

/// URL の問い合わせから署名の期限を読む。
///
/// - `expires` があればその値を使う (SoundCloud)。数でなければ None (`Policy` は見ない)
/// - `expires` が無ければ `Policy` (CloudFront の URL 向けの base64 の JSON) の
///   `Statement[0].Condition.DateLessThan.AWS:EpochTime` を読む (ニコニコ動画)
///
/// # 引数
/// - `url`: 断片の URL
///
/// # 戻り値
/// UNIX 時刻の秒。どちらも無い、または読めなければ None
///
/// # 呼び出し例
/// `let expires = expires_of(&url);`
pub fn expires_of(url: &Url) -> Option<i64> {
	let mut policy = None;
	for (name, value) in url.query_pairs() {
		if name == EXPIRES_QUERY {
			return value.parse().ok();
		}
		if name == POLICY_QUERY && policy.is_none() {
			policy = Some(value);
		}
	}
	policy.and_then(|policy| policy_expiry(&policy))
}

/// CloudFront の `Policy` の値から `DateLessThan` を読む。
///
/// # 引数
/// - `policy`: `Policy` の問い合わせの値 (URL の符号は外したもの)
///
/// # 戻り値
/// UNIX 時刻の秒。base64 や JSON が読めない、項目が無ければ None
///
/// # 呼び出し例
/// `let expires = policy_expiry("eyJTdGF0ZW1lbnQiOltdfQ__");`
fn policy_expiry(policy: &str) -> Option<i64> {
	let standard: String = policy
		.chars()
		.map(|c| {
			POLICY_BASE64_REPLACEMENTS
				.iter()
				.find(|(from, _)| *from == c)
				.map_or(c, |(_, to)| *to)
		})
		.collect();
	let json = base64::engine::general_purpose::STANDARD_PAD_INDIFFERENT
		.decode(standard)
		.ok()?;
	let parsed: CloudFrontPolicy = serde_json::from_slice(&json).ok()?;
	parsed
		.statement
		.first()
		.map(|statement| statement.condition.date_less_than.epoch_time)
}

/// 初期化の断片の全体を取る。
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 初期化の断片の URL
/// - `cookie`: `Cookie` の見出しの値。None なら付けない
///
/// # 戻り値
/// 初期化の断片の全体
///
/// # エラー
/// `Http` (200 以外)、`Transport`、`HostNotAllowed` (転送された)、`UnexpectedShape` (大きすぎる)。
///
/// # 呼び出し例
/// `let init = fetch_init(client, playlist.init_url(), cookie).await?;`
async fn fetch_init(
	client: &reqwest::Client,
	url: &Url,
	cookie: Option<&HeaderValue>,
) -> Result<Vec<u8>, HlsError> {
	let response = with_cookie(client.get(url.clone()), cookie)
		.send()
		.await
		.map_err(HlsError::transport)?;
	check_not_redirected(&response, url)?;
	if response.status() != StatusCode::OK {
		return Err(HlsError::Http(response.status()));
	}
	read_body_limited(response, MAX_INIT_BYTES).await
}

/// 断片 1 つへの要求に共通のもの。
struct FragmentRequest<'a> {
	client: &'a reqwest::Client,
	/// 断片の URL (署名を含む。ログに出さない)
	url: &'a Url,
	/// `Cookie` の見出しの値。None なら付けない
	cookie: Option<&'a HeaderValue>,
}

/// 断片の先頭を取り、`mdat` の見出しまで読めるまで足りない分を取り直す (暗号化の無い一覧)。
///
/// - 取り直しは、要るバイト数と今の大きさの 2 倍の大きい方まで (取り直しの回数を抑えるため)。
///   上限は断片の全長と `MAX_FRAGMENT_HEADER_BYTES` の小さい方
/// - 中身 (`mdat` の中身) は断片のファイルの終わりまでちょうど続くものだけを受ける。
///   後ろに別の `moof`・`mdat` などがあると、その分の音が目録から落ちるため断る
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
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
/// `let fragment = fetch_fragment(&request, &init, 4096).await?;`
async fn fetch_fragment(
	request: &FragmentRequest<'_>,
	init: &InitInfo,
	header_bytes: usize,
) -> Result<FetchedFragment, HlsError> {
	let first_len = header_bytes.max(1) as u64;
	let (mut head, file_len) = fetch_range(request, 0, first_len, None).await?;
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
				let (more, _) = fetch_range(request, have, target - have, Some(file_len)).await?;
				head.extend_from_slice(&more);
			}
		}
	}
}

/// 暗号化した断片の先頭を取って解き、`mdat` の見出しまで読めるまで足りない分を取り直す。
///
/// - 最初の取得は `header_bytes` を 16 の倍数に切り上げた大きさ。取り直しも 16 の倍数の区切りまで取る
/// - 取るたびに、つないだ全体 (16 の倍数の分) を先頭から解き直して読む (埋め草は外さない)
/// - 配信元が Range を無視して 200 で全体を返したら、本文を `MAX_ENCRYPTED_SEGMENT_BYTES` まで読み切る
///   (接続を使い回せるようにするため。断片は 100KB 前後)。全長は読んだ本文の大きさにし、
///   `Content-Length` には頼らない (chunked で返す配信元があるため)。取り直しは起きない
/// - 全長は暗号文の大きさ。中身は、その末尾の PKCS#7 の埋め草 (1〜16 バイト) の手前でちょうど終わるものだけを受ける
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
/// - `init`: 初期化の断片から読んだ情報
/// - `header_bytes`: 最初に取る大きさ (16 の倍数に切り上げて使う)
/// - `cipher`: 復号の器
/// - `segment`: 一覧の中の断片の順 (IV を決めるため)
///
/// # 戻り値
/// 断片の情報と全長 (暗号文の大きさ)
///
/// # エラー
/// `fetch_range` の失敗、`Http` (206・200 以外)、`Transport`、`HostNotAllowed` (転送された)。
/// 200 の本文が上限を超えた・`Content-Length` と違う、暗号文の全長が上限を超える・16 の倍数でない、
/// 断片が想定の形から外れた、見出しが断片の全長か上限を超える、中身が断片の外に出る、
/// 中身の後ろに埋め草以外のデータがあるときは `UnexpectedShape`。
///
/// # 呼び出し例
/// `let fragment = fetch_encrypted_fragment(&request, &init, 4096, &cipher, 0).await?;`
async fn fetch_encrypted_fragment(
	request: &FragmentRequest<'_>,
	init: &InitInfo,
	header_bytes: usize,
	cipher: &SegmentCipher,
	segment: usize,
) -> Result<FetchedFragment, HlsError> {
	let first_len = round_up_to_block(header_bytes.max(1) as u64)?;
	let (mut head, file_len) = open_encrypted(request, first_len).await?;
	if file_len > MAX_ENCRYPTED_SEGMENT_BYTES as u64 {
		return Err(HlsError::UnexpectedShape("encrypted fragment too large"));
	}
	if file_len == 0 || !file_len.is_multiple_of(BLOCK_LEN) {
		return Err(HlsError::UnexpectedShape("ciphertext not block aligned"));
	}
	loop {
		let have = head.len() as u64;
		let aligned = usize::try_from(have.min(file_len) / BLOCK_LEN * BLOCK_LEN)
			.map_err(|_| HlsError::UnexpectedShape("fragment header too large"))?;
		let plain = cipher.decrypt_prefix(segment, head.get(..aligned).unwrap_or_default())?;
		match parse_fragment(&plain, init) {
			Ok(info) => {
				let payload_end = info
					.payload_start
					.checked_add(info.payload_len)
					.ok_or(HlsError::UnexpectedShape("payload too large"))?;
				if payload_end >= file_len {
					return Err(HlsError::UnexpectedShape("payload beyond fragment"));
				}
				// PKCS#7 の埋め草は 1〜16 バイト。中身の終わりの次の区切りの終わりが暗号文の終わりと一致する
				if (payload_end / BLOCK_LEN + 1) * BLOCK_LEN != file_len {
					// 後ろに続きがある。2 つ目以降の `moof` + `mdat` の組を読むため、断片の全体を取って解く
					let info =
						read_all_pairs(request, init, cipher, segment, head, file_len).await?;
					return Ok(FetchedFragment { info, file_len });
				}
				return Ok(FetchedFragment { info, file_len });
			}
			Err(FragmentError::Unexpected(reason)) => {
				return Err(HlsError::UnexpectedShape(reason))
			}
			Err(FragmentError::NeedMore(need)) => {
				let need = need as u64;
				if need > file_len || have >= file_len {
					return Err(HlsError::UnexpectedShape("fragment header beyond file"));
				}
				if need > MAX_FRAGMENT_HEADER_BYTES {
					return Err(HlsError::UnexpectedShape("fragment header too large"));
				}
				let target = round_up_to_block(need.max(have.saturating_mul(2)))?
					.min(file_len)
					.min(MAX_FRAGMENT_HEADER_BYTES);
				// ここに来るのは 206 のときだけ (200 は本文を読み切っていて `have >= file_len` で上で断る)
				let (more, _) = fetch_range(request, have, target - have, Some(file_len)).await?;
				head.extend_from_slice(&more);
			}
		}
	}
}

/// 暗号化した断片の残りを取って全体を解き、`moof` + `mdat` の組をすべて読む。
///
/// - 断片の全体は `MAX_ENCRYPTED_SEGMENT_BYTES` まで (実物は 70〜130KB)
/// - 最後の組の中身の終わりが、埋め草を外した平文の終わりと一致すること
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
/// - `init`: 初期化の断片から読んだ情報
/// - `cipher`: 復号の器
/// - `segment`: 一覧の中の断片の順 (IV を決めるため)
/// - `head`: 読み済みの先頭 (200 なら全体)
/// - `file_len`: 暗号文の全長
///
/// # 戻り値
/// 組をつないだ断片の情報
///
/// # エラー
/// 断片が上限より大きい、残りの取得の失敗 (`fetch_range` と同じ)、埋め草が不正、組が想定の形から外れた、
/// 中身の後ろに埋め草以外のデータがあるときは `UnexpectedShape` など
///
/// # 呼び出し例
/// `let info = read_all_pairs(&request, &init, &cipher, 1012, head, file_len).await?;`
async fn read_all_pairs(
	request: &FragmentRequest<'_>,
	init: &InitInfo,
	cipher: &SegmentCipher,
	segment: usize,
	mut head: Vec<u8>,
	file_len: u64,
) -> Result<FragmentInfo, HlsError> {
	if file_len > MAX_ENCRYPTED_SEGMENT_BYTES as u64 {
		return Err(HlsError::UnexpectedShape("encrypted fragment too large"));
	}
	let have = head.len() as u64;
	if have < file_len {
		let (rest, _) = fetch_range(request, have, file_len - have, Some(file_len)).await?;
		head.extend_from_slice(&rest);
	}
	let whole = usize::try_from(file_len)
		.ok()
		.and_then(|len| head.get(..len))
		.ok_or(HlsError::UnexpectedShape(
			"fragment shorter than its length",
		))?;
	let plain = cipher.decrypt_whole(segment, whole)?;
	let info = parse_fragment_parts(&plain, init).map_err(|error| match error {
		FragmentError::Unexpected(reason) => HlsError::UnexpectedShape(reason),
		FragmentError::NeedMore(_) => HlsError::UnexpectedShape("truncated fragment"),
	})?;
	// `parse_fragment_parts` は最後の組が全体の終わりで閉じるときだけ成功するが、目録の前提のため改めて確かめる
	let last_end = info
		.parts
		.last()
		.and_then(|part| part.start.checked_add(part.len));
	if last_end != Some(plain.len() as u64) {
		return Err(HlsError::UnexpectedShape("trailing data after mdat"));
	}
	Ok(info)
}

/// 暗号化した断片の最初の取得を送る。206 なら範囲を、200 (Range の無視) なら本文の全体を読む。
///
/// - 200 の本文は `MAX_ENCRYPTED_SEGMENT_BYTES` まで読み切り、全長は読んだ大きさにする。
///   `Content-Length` が無くても受け、あって本文の大きさと違えば断る
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
/// - `len`: 最初に取る大きさ (16 の倍数。206 のときの範囲)
///
/// # 戻り値
/// (読んだ先頭 (200 なら全体), 全長)
///
/// # エラー
/// - `Http`: 206・200 以外の状態コード (3xx を含む)
/// - `Transport`・`HostNotAllowed`: `fetch_range` と同じ
/// - `UnexpectedShape`: 206 の `Content-Range` や本文が範囲と合わない、200 の本文が上限を超えた・`Content-Length` と違う
///
/// # 呼び出し例
/// `let (head, file_len) = open_encrypted(&request, 4096).await?;`
async fn open_encrypted(
	request: &FragmentRequest<'_>,
	len: u64,
) -> Result<(Vec<u8>, u64), HlsError> {
	let end = len.max(1) - 1;
	let response = send_range(request, 0, end).await?;
	if response.status() == StatusCode::OK {
		let declared = response.content_length();
		let body = read_body_limited(response, MAX_ENCRYPTED_SEGMENT_BYTES).await?;
		let file_len = body.len() as u64;
		if declared.is_some_and(|declared| declared != file_len) {
			return Err(HlsError::UnexpectedShape(
				"body length differs from Content-Length",
			));
		}
		return Ok((body, file_len));
	}
	read_partial(response, 0, end, None).await
}

/// 大きさを 16 の倍数に切り上げる。
///
/// # 引数
/// - `len`: 大きさ (バイト)
///
/// # 戻り値
/// 16 の倍数に切り上げた大きさ
///
/// # エラー
/// 切り上げで `u64` を超えるとき `UnexpectedShape`。
///
/// # 呼び出し例
/// `assert_eq!(round_up_to_block(4000)?, 4000_u64.div_ceil(16) * 16);`
fn round_up_to_block(len: u64) -> Result<u64, HlsError> {
	len.div_ceil(BLOCK_LEN)
		.checked_mul(BLOCK_LEN)
		.ok_or(HlsError::UnexpectedShape("range too large"))
}

/// 断片の `start` から `len` バイトを Range で取る。
///
/// - 応答は 206 で、`Content-Range` の開始が `start` と一致し、本文が範囲の大きさと一致するものだけを受ける
/// - 範囲が全長を超えるときは、配信元が切り詰めた範囲を受ける
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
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
/// `let (bytes, total) = fetch_range(&request, 0, 4096, None).await?;`
async fn fetch_range(
	request: &FragmentRequest<'_>,
	start: u64,
	len: u64,
	expected_total: Option<u64>,
) -> Result<(Vec<u8>, u64), HlsError> {
	let end = start + len.max(1) - 1;
	let response = send_range(request, start, end).await?;
	read_partial(response, start, end, expected_total).await
}

/// 断片へ `Range: bytes=<start>-<end>` の要求を送る。
///
/// # 引数
/// - `request`: 断片の URL・client・Cookie
/// - `start`: 開始の位置
/// - `end`: 終わりの位置 (含む)
///
/// # 戻り値
/// 応答 (状態コードは確かめない)
///
/// # エラー
/// `Transport` (送信の失敗)、`HostNotAllowed` (転送された)。
///
/// # 呼び出し例
/// `let response = send_range(&request, 0, 4095).await?;`
async fn send_range(
	request: &FragmentRequest<'_>,
	start: u64,
	end: u64,
) -> Result<reqwest::Response, HlsError> {
	let response = with_cookie(request.client.get(request.url.clone()), request.cookie)
		.header(RANGE, format!("bytes={start}-{end}"))
		.send()
		.await
		.map_err(HlsError::transport)?;
	check_not_redirected(&response, request.url)?;
	Ok(response)
}

/// 206 の応答を確かめ、本文を読む。
///
/// # 引数
/// - `response`: `send_range` の応答
/// - `start`・`end`: 要求した範囲 (終わりを含む)
/// - `expected_total`: 前に得た全長。違えば失敗にする
///
/// # 戻り値
/// (本文, 全長)
///
/// # エラー
/// `fetch_range` と同じ (`Transport` は受信の失敗)。
///
/// # 呼び出し例
/// `let (bytes, total) = read_partial(response, 0, 4095, None).await?;`
async fn read_partial(
	response: reqwest::Response,
	start: u64,
	end: u64,
	expected_total: Option<u64>,
) -> Result<(Vec<u8>, u64), HlsError> {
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

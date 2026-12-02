//! 断片の目録から 1 つの断片化していない MP4 を組み立てて見せる Songbird の入力。
//!
//! 仮想のファイル:
//! - 並びは「組み直した `ftyp` + `moov` + `mdat` の見出し (`HlsIndex::head`)、断片 0 の中身、断片 1 の中身、…」。
//!   全長は `HlsIndex::total_len` (`byte_len` と `SeekFrom::End` に使う)
//! - 見出しの範囲の読み取りはメモリから返す (通信しない)
//! - 中身の読み取りは、その断片のファイルの中身の位置へ Range で取る
//! - 目録が鍵を持つ (暗号化した断片) ときだけ、中身の読み取りは断片を丸ごと Range なしで取り、解いてから中身を切り出す。
//!   1 回の取得は断片の中身の全体 (読み手が待つ取得は位置を含む断片の中身の先頭から)。解いた中身は断片の番号ごとに
//!   2 つまで持ち、同じ断片の別の位置の読み取りは通信せずに返す。断片・一覧・鍵の要求には解決結果の `hls_cookie` を付ける。
//!   取り直しでは新しい一覧の鍵を 1 回だけ取り、URL・鍵・Cookie をまとめて差し替えて持ち分を捨てる
//!
//! 方式 (`ChunkedRequest` と同じ規則を、断片の中の位置で当てる):
//! - 読み手が待つ取得は `initial_chunk_size` 単位 (断片の中身の先頭からの境界に揃える)、先読みは `chunk_size`。
//!   1 回の取得は 1 つの断片の中に収め、断片の終わりで切る
//! - 現在のチャンクを半分読んだら次のチャンクを先読みする。断片の終わりに届いたら次の断片の中身の先頭から取る
//! - 再試行するのは一時的な失敗 (`ChunkError::is_transient`) だけ。恒久的な 4xx・転送 (3xx) はその場で入力を失敗させる。
//!   転送はたどらない (渡す client は `redirect::Policy::none()` にする。たどる client で URL が変わったときも断る)
//! - 断片の URL は `ArcSwap` に持つ。先読みの前に目録の期限までの残りが `refresh_margin` 以下のとき、
//!   読み手が待つ取得の前に期限を過ぎているとき、または 403 を受けたとき、`UrlRefresher` で一覧の URL を得て
//!   一覧を取り直し、断片の URL だけを差し替える。見出しは取り直さない
//! - 読み手が待つ取得 (再生の開始、シークの直後) では、期限の前の取り直しをしない。まだ使える URL で先に取り、
//!   取り直し (ワーカーの解決と一覧の取得) の分だけ音を遅らせないため。続く先読みが取り直す
//! - 取り直した一覧の断片の数か `EXTINF` が目録と違えば、バイト位置が使えないため入力を失敗させる (`PlaylistChanged`)。
//!   応答の `Content-Range` の全長が目録の断片の全長と違うときも失敗させる (`SegmentLengthChanged`)
//! - 取り直した一覧の URL も `HostPolicy` で確かめる (`fetch_playlist`)。断片の要求の前にも URL を確かめ直す
//! - 読み取り・先読み・再試行・取り消し (`ChunkCancel`)・失敗の記録 (`ChunkFailure`)・読み取りの見張り (`ReadActivity`) は
//!   `ranged::RangeStream` が行い、`ChunkedRequest` と共有する。音声のバックエンドからは同じに見える。
//!   取り消しは失敗として記録しない。ここに置くのは、この取得先に固有の部分 (`HlsBackend`) だけ
//! - 一覧と断片の URL は署名を含むため、ログにもエラーにも URL を出さない
//!
//! 注意:
//! - 取得中のタスクは 1 つだけ持つ。別のチャンクを要求するときは前のタスクを中断し、その結果は読まない
//! - `available_at` (YouTube の URL の待ち) は扱わない。SoundCloud の解決結果には無いため。
//!   取り直しの上限 (`refresh_timeout`) にもその待ちの分を含めない (`ChunkConfig::without_available_wait`)
//! - 解決結果の `http_headers` は付けない。目録を作る取得 (`build_index`) と同じ要求にそろえるため
//!
//! 呼び出し方:
//! ```ignore
//! let request = HlsRequest::new(
//!     client, stream, index, resolver,
//!     ChunkConfig::from_config(&cfg), HlsRefreshConfig::soundcloud_from_config(&cfg),
//! );
//! let failure = request.failure(); // バックエンドがトラックの終了時に failure.get() を見る
//! let cancel = request.cancel_handle(); // 曲を止めるときに cancel.cancel()
//! let input: Input = request.into();
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use reqwest::header::CONTENT_RANGE;
use reqwest::Client;
use tokio::time::timeout;
use url::Url;

use super::encrypted::{fetch_payload, slice_payload, DecryptedCache, WholeSegment};
use super::index::{expires_of, parse_content_range};
use super::{
	cookie_header, fetch_key, fetch_playlist, Encryption, HlsError, HlsIndex, HostPolicy,
	SegmentCipher,
};
use crate::audio::ranged::{
	fetch_range_once, ChunkConfig, ChunkError, ExpiryGate, RangeBackend, RangeCheck, RangeRequest,
	RangeStream, RangeTexts, UrlRefresher,
};
use crate::config::{Config, HlsSourceConfig};
use crate::domain::{HlsCookie, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey};

/// 最初の取得先 (目録の URL・鍵・解決結果の Cookie) の世代。
const FIRST_GENERATION: u64 = 0;

/// 一覧の取り直しの設定。
#[derive(Debug, Clone)]
pub struct HlsRefreshConfig {
	/// 一覧と断片の URL の判定
	pub policy: HostPolicy,
	/// 取り直した一覧の断片の数の上限
	pub max_segments: u32,
	/// 一覧の取得 (送信から本文の読み終わりまで) の上限。`UrlRefresher::refresh` の上限 (`refresh_timeout`) とは別に数える。
	/// 暗号化した目録の取り直しでは、鍵の取得の上限にも使う
	pub playlist_timeout: Duration,
	/// 取り直した一覧の暗号化の扱い (SoundCloud は `Reject`、ニコニコ動画は `AllowAes128`)
	pub encryption: Encryption,
}

impl HlsRefreshConfig {
	/// SoundCloud の設定から作る。
	///
	/// - `from_source` に `[soundcloud]` と `Encryption::Reject` を渡したものと同じ
	/// - 一覧の取得の上限は、チャンクの 1 回の取得の上限 (`playback.chunk_fetch_timeout_secs`) と同じにする。
	///   どちらも配信元への 1 回の HTTP の要求のため
	///
	/// # 引数
	/// - `config`: 設定全体
	///
	/// # 戻り値
	/// 一覧の取り直しの設定
	///
	/// # 例
	/// `let hls = HlsRefreshConfig::soundcloud_from_config(&cfg);`
	pub fn soundcloud_from_config(config: &Config) -> Self {
		Self::from_source(
			&HlsSourceConfig::from(&config.soundcloud),
			Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
			Encryption::Reject,
		)
	}

	/// ニコニコ動画の設定 (`[niconico]`) から作る。暗号化 (AES-128) した一覧を受ける。
	///
	/// # 引数
	/// - `config`: 全体の設定
	///
	/// # 戻り値
	/// 一覧の取り直しの設定
	///
	/// # 例
	/// `let hls = HlsRefreshConfig::niconico_from_config(&cfg);`
	pub fn niconico_from_config(config: &Config) -> Self {
		Self::from_source(
			&HlsSourceConfig::from(&config.niconico),
			Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
			Encryption::AllowAes128,
		)
	}

	/// 配信元の HLS の設定から作る。
	///
	/// - 判定は配信元の `segment_hosts` で、https だけを許す
	/// - 断片の数の上限は配信元の `max_segments` (目録を作るときと同じ)
	///
	/// # 引数
	/// - `config`: 配信元 (`[soundcloud]`・`[niconico]`) の HLS の設定
	/// - `playlist_timeout`: 一覧と鍵の 1 回の取得の上限
	/// - `encryption`: 取り直した一覧の暗号化の扱い
	///
	/// # 戻り値
	/// 一覧の取り直しの設定
	///
	/// # 例
	/// ```ignore
	/// let hls = HlsRefreshConfig::from_source(
	///     &HlsSourceConfig::from(&cfg.niconico),
	///     Duration::from_secs(cfg.playback.chunk_fetch_timeout_secs),
	///     Encryption::AllowAes128,
	/// );
	/// ```
	pub fn from_source(
		config: &HlsSourceConfig,
		playlist_timeout: Duration,
		encryption: Encryption,
	) -> Self {
		Self {
			policy: HostPolicy::from_source(config),
			max_segments: config.max_segments,
			playlist_timeout,
			encryption,
		}
	}
}

/// 断片の取得先。取り直すたびに丸ごと差し替える (URL・鍵・Cookie を同時に替えるため)。
///
/// - 鍵と Cookie を持つため `Debug` を付けない
struct SegmentSources {
	/// 取り直した断片の URL (一覧の順)。None は目録の URL を使う (URL を写して持たないため)
	urls: Option<Vec<Url>>,
	/// 断片の URL の `expires` の一番早い値 (UNIX 秒)。無ければ None
	expires_at: Option<i64>,
	/// 断片の復号の器。暗号化しない目録は None。取り直しで新しい鍵のものに替える
	cipher: Option<Arc<SegmentCipher>>,
	/// 暗号化した断片・一覧・鍵の要求に付ける Cookie。暗号化しない目録では使わない
	cookie: Option<HlsCookie>,
	/// 取得先の世代。取り直すたびに増やし、解いた断片の持ち分をこの世代に結び付ける
	generation: u64,
}

/// 取り直しの解決結果に Cookie が無かったときの失敗の文面。
const MISSING_REFRESH_COOKIE_MESSAGE: &str = "取り直した解決結果に配信の Cookie がありません";

/// 取得先を、今のものより世代が新しいときだけ差し替える。
///
/// - 取り直しが重なり、世代の小さい結果が後から届いても、新しい取得先を古いもので上書きしない
///
/// # 引数
/// - `sources`: 今の取得先の入れ物
/// - `fresh`: 差し替える候補
///
/// # 戻り値
/// 差し替えたら true。今の世代が候補以上なら何もせず false
///
/// # 例
/// `let stored = store_if_newer(&self.sources, fresh);`
fn store_if_newer(sources: &ArcSwap<SegmentSources>, fresh: SegmentSources) -> bool {
	let fresh = Arc::new(fresh);
	let previous = sources.rcu(|current| {
		if current.generation >= fresh.generation {
			Arc::clone(current)
		} else {
			Arc::clone(&fresh)
		}
	});
	previous.generation < fresh.generation
}

/// 断片の目録の仮想のファイルを読む取得先。`HlsStream` の中で使う。
///
/// - 仮想のファイルは「見出し + 断片の中身をつないだもの」。見出しはメモリから返す
/// - 1 回の取得は 1 つの断片の中身に収め、断片の中身の終わりで切る。暗号化した目録は断片の中身を丸ごと取って解く
/// - 一覧と鍵の取り直し、断片の全長の変化の検知、解いた断片の持ち分はここで行う
pub struct HlsBackend {
	client: Client,
	key: TrackKey,
	format_id: String,
	index: Arc<HlsIndex>,
	sources: ArcSwap<SegmentSources>,
	/// 取得先の世代の数え。取り直しのたびに 1 つ進める
	generations: AtomicU64,
	/// 解いた断片の中身の持ち分 (暗号化した目録だけで使う)
	decrypted: DecryptedCache,
	refresher: Arc<dyn UrlRefresher>,
	chunk: ChunkConfig,
	hls: HlsRefreshConfig,
	/// 期限前の取り直しを `expiry_recheck_interval` に 1 回ずつ許す門
	expiry: ExpiryGate,
}

impl HlsBackend {
	/// 目録が暗号化した断片を指すか。暗号化した目録は断片を丸ごと取って解く読み方にする。
	///
	/// # 戻り値
	/// 目録が鍵を持てば true
	///
	/// # 例
	/// `if self.is_encrypted() { ... }`
	fn is_encrypted(&self) -> bool {
		self.index.cipher().is_some()
	}

	/// 仮想のファイルの位置を中身に含む断片の番号を返す。
	///
	/// # 引数
	/// - `pos`: 仮想のファイルの位置
	///
	/// # 戻り値
	/// 断片の番号。見出しの範囲、全長以降なら None
	///
	/// # 例
	/// `let segment = self.segment_at(pos)?;`
	fn segment_at(&self, pos: u64) -> Option<usize> {
		let segments = self.index.segments();
		let found =
			segments.partition_point(|s| s.virtual_offset().saturating_add(s.payload_len()) <= pos);
		let segment = segments.get(found)?;
		(segment.virtual_offset() <= pos).then_some(found)
	}

	/// 仮想のファイルの位置を含む断片の中身の終わり (含まない) を返す。
	///
	/// # 引数
	/// - `pos`: 仮想のファイルの位置
	///
	/// # 戻り値
	/// 断片の中身の終わりの仮想のファイルの位置 (含まない)。`pos` が見出しの範囲、全長以降なら None
	///
	/// # エラー
	/// なし (中身の外は None で表す)
	///
	/// # 例
	/// `let end = (start + size).min(self.segment_end(start)?);`
	fn segment_end(&self, pos: u64) -> Option<u64> {
		let segment = self.index.segments().get(self.segment_at(pos)?)?;
		Some(
			segment
				.virtual_offset()
				.saturating_add(segment.payload_len()),
		)
	}

	/// 断片の今の URL を返す。取り直していれば取り直した URL。写さずに借りる。
	///
	/// # 引数
	/// - `sources`: 今の取得先 (`self.sources.load_full()` で得たもの)
	/// - `segment`: 断片の番号
	///
	/// # 戻り値
	/// 断片の URL。番号が範囲の外なら None
	///
	/// # 例
	/// `let sources = self.sources.load_full(); let url = self.url_in(&sources, 3)?;`
	fn url_in<'a>(&'a self, sources: &'a SegmentSources, segment: usize) -> Option<&'a Url> {
		match &sources.urls {
			Some(urls) => urls.get(segment),
			None => self.index.segments().get(segment).map(|s| s.url()),
		}
	}

	/// 取得の前の取り直しが要るかを判定する。要るときは次の確認を `expiry_recheck_interval` 後に延ばす。
	///
	/// - 先読みは期限までの残りが `refresh_margin` 以下なら取り直す
	/// - 読み手が待つ取得は期限を過ぎたときだけ取り直す (まだ使える URL で取り、音を遅らせないため)
	///
	/// # 引数
	/// - `prefetch`: 先読みの取得か
	///
	/// # 戻り値
	/// 取り直すべきなら今の URL の期限 (UNIX 秒)。期限が不明 (None)、余裕がある、前回の試みから間が無いときは None
	///
	/// # 例
	/// `if let Some(expires_at) = self.expiry_due(prefetch) { ... }`
	fn expiry_due(&self, prefetch: bool) -> Option<i64> {
		let margin = if prefetch {
			self.chunk.refresh_margin
		} else {
			Duration::ZERO
		};
		self.expiry.due(
			self.sources.load().expires_at,
			margin,
			self.chunk.expiry_recheck_interval,
		)
	}

	/// 一覧を取り直し、断片の URL を差し替える。見出しは取り直さない。
	///
	/// - `UrlRefresher` で一覧の URL を得る (上限は `refresh_timeout`)。一覧の取得は `fetch_playlist` (上限は `playlist_timeout`)
	/// - 断片の数と各断片の `EXTINF` が目録と同じときだけ差し替える
	/// - 暗号化した目録では、取り直しの解決結果の `hls_cookie` を一覧と鍵の要求に付け、
	///   形を確かめた後に新しい一覧の鍵を 1 回だけ取る (`so` の鍵の URL は 1 回しか使えないため)。
	///   URL・鍵・Cookie をまとめて差し替え、解いた断片の持ち分を捨てる
	/// - 暗号化しない目録の要求は今までと同じ (Cookie を付けない)
	///
	/// # エラー
	/// - `Refresh`: `UrlRefresher` の失敗。打ち切りは `Refresh(ResolveError::Timeout)`
	/// - `Source` (`HlsError`): 一覧の URL が読めない (`UnexpectedShape`)・許可の外 (`HostNotAllowed`)、一覧の取得や読み取りの失敗、
	///   鍵の取得の失敗、一覧の暗号化の有無が目録と違う (`UnexpectedShape`)
	/// - `PlaylistChanged`: 断片の数か `EXTINF` が目録と違う。URL は差し替えない
	///
	/// # 例
	/// `self.refresh_playlist().await?;`
	async fn refresh_playlist(&self) -> Result<(), ChunkError> {
		let fresh = timeout(
			self.chunk.refresh_timeout,
			self.refresher.refresh(&self.key, &self.format_id),
		)
		.await
		.map_err(|_| ChunkError::Refresh(ResolveError::Timeout))?
		.map_err(ChunkError::Refresh)?;
		let url = Url::parse(&fresh.url)
			.map_err(|_| ChunkError::from(HlsError::UnexpectedShape("invalid playlist url")))?;
		let encrypted = self.is_encrypted();
		let cookie = if encrypted {
			// 暗号化した配信は Cookie なしでは取れない。付けずに要求せず、最初の解決と同じく内部の失敗にする
			Some(fresh.hls_cookie.ok_or_else(|| {
				ChunkError::Refresh(ResolveError::Worker {
					code: ResolveErrorCode::Internal,
					message: MISSING_REFRESH_COOKIE_MESSAGE.to_owned(),
				})
			})?)
		} else {
			None
		};
		let cookie_str = cookie.as_ref().map(HlsCookie::as_str);
		let playlist = fetch_playlist(
			&self.client,
			&url,
			&self.hls.policy,
			self.hls.max_segments,
			self.hls.playlist_timeout,
			cookie_str,
			self.hls.encryption,
		)
		.await
		.map_err(ChunkError::from)?;
		if playlist.key().is_some() != encrypted {
			return Err(
				HlsError::UnexpectedShape("playlist encryption and cipher disagree").into(),
			);
		}
		let indexed = self.index.segments();
		let same_shape = playlist.segments().len() == indexed.len()
			&& playlist
				.segments()
				.iter()
				.zip(indexed)
				.all(|(fresh, old)| fresh.duration() == old.duration());
		if !same_shape {
			return Err(ChunkError::PlaylistChanged);
		}
		let cipher = match playlist.key() {
			Some(key_ref) => {
				let key = fetch_key(
					&self.client,
					key_ref.uri(),
					&self.hls.policy,
					cookie_str,
					self.hls.playlist_timeout,
				)
				.await
				.map_err(ChunkError::from)?;
				Some(Arc::new(SegmentCipher::new(
					key,
					key_ref.iv(),
					playlist.media_sequence(),
				)))
			}
			None => None,
		};
		let urls: Vec<Url> = playlist
			.into_segments()
			.into_iter()
			.map(|segment| segment.into_parts().0)
			.collect();
		let expires_at = urls.iter().filter_map(expires_of).min();
		let generation = self.generations.fetch_add(1, Ordering::SeqCst) + 1;
		let stored = store_if_newer(
			&self.sources,
			SegmentSources {
				urls: Some(urls),
				expires_at,
				cipher,
				cookie,
				generation,
			},
		);
		if stored {
			self.decrypted.reset(generation);
		}
		tracing::info!(key = %self.key.log_label(), encrypted, "断片の URL を取り直しました");
		Ok(())
	}

	/// 暗号化した断片を丸ごと取って解き、中身を持ち分に入れ、断片のファイルの中の範囲を切り出して返す。1 回だけ要求する。
	///
	/// - URL・鍵・Cookie は今の取得先 (`sources`) のものを使う。持ち分は取得先の世代に結び付ける
	///
	/// # 引数
	/// - `segment`: 断片の番号
	/// - `file_start`: 断片のファイルの中の開始バイト。中身の中にあること
	///   (`payload_start() + 中身の中の位置`。`moof` + `mdat` の組が複数ある断片ではファイルの中の位置と一致しない)
	/// - `file_end`: 断片のファイルの中の終了バイト (含まない)
	///
	/// # 戻り値
	/// 切り出したバイト列 (長さは `file_end - file_start`)
	///
	/// # エラー
	/// `fetch_payload` のエラー。番号が範囲の外、取得先が鍵を持たない、Cookie が見出しの値に使えない、
	/// 範囲が中身の外のときは `Source` (`HlsError::UnexpectedShape`)
	///
	/// # 例
	/// `let data = self.fetch_decrypted(3, 1200, 5296).await?;`
	async fn fetch_decrypted(
		&self,
		segment: usize,
		file_start: u64,
		file_end: u64,
	) -> Result<Bytes, ChunkError> {
		let sources = self.sources.load_full();
		let (Some(url), Some(indexed)) = (
			self.url_in(&sources, segment),
			self.index.segments().get(segment),
		) else {
			return Err(HlsError::UnexpectedShape("segment out of range").into());
		};
		let Some(cipher) = sources.cipher.as_deref() else {
			return Err(HlsError::UnexpectedShape("missing segment cipher").into());
		};
		let cookie = cookie_header(sources.cookie.as_ref().map(HlsCookie::as_str))?;
		let target = WholeSegment {
			segment,
			url,
			indexed,
			cipher,
		};
		let payload = fetch_payload(
			&self.client,
			&target,
			cookie.as_ref(),
			&self.hls.policy,
			self.chunk.fetch_timeout,
		)
		.await?;
		self.decrypted
			.insert(sources.generation, segment, payload.clone());
		slice_payload(&payload, indexed, file_start, file_end)
	}

	/// 持ち分にある断片の中身から、断片のファイルの中の範囲を切り出す。通信しない。
	///
	/// # 引数
	/// - `segment`: 断片の番号
	/// - `file_start`: 断片のファイルの中の開始バイト (暗号化した断片では `payload_start() + 中身の中の位置`)
	/// - `file_end`: 断片のファイルの中の終了バイト (含まない)
	///
	/// # 戻り値
	/// 切り出したバイト列。今の世代の持ち分に無い、範囲が中身の外なら None
	///
	/// # 例
	/// `if let Some(data) = self.cached_range(3, start, end) { return Ok(data); }`
	fn cached_range(&self, segment: usize, file_start: u64, file_end: u64) -> Option<Bytes> {
		let generation = self.sources.load().generation;
		let payload = self.decrypted.get(generation, segment)?;
		let indexed = self.index.segments().get(segment)?;
		slice_payload(&payload, indexed, file_start, file_end).ok()
	}

	/// 断片のファイルの範囲を 1 回だけ取る。暗号化した目録は断片を丸ごと取って解き、暗号化しない目録は Range で取る。
	///
	/// # 引数
	/// - `segment`: 断片の番号
	/// - `file_start`: 断片のファイルの中の開始バイト (暗号化した断片では `payload_start() + 中身の中の位置`)
	/// - `file_end`: 断片のファイルの中の終了バイト (含まない)
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `file_end - file_start`)
	///
	/// # エラー
	/// `fetch_decrypted` または `fetch_range` のエラー
	///
	/// # 例
	/// `let data = self.fetch_attempt(3, 1200, 5296).await?;`
	async fn fetch_attempt(
		&self,
		segment: usize,
		file_start: u64,
		file_end: u64,
	) -> Result<Bytes, ChunkError> {
		if self.is_encrypted() {
			self.fetch_decrypted(segment, file_start, file_end).await
		} else {
			self.fetch_range(segment, file_start, file_end).await
		}
	}

	/// 断片のファイルの範囲を 1 回だけ要求する。
	///
	/// - 206 だけを受け付ける (3xx を含むほかの状態は `Status`)。403 は `Forbidden`
	/// - `Content-Range` の全長が目録の断片の全長と違えば `SegmentLengthChanged`
	/// - 本文を読む前に `Content-Length` を確かめ、読む量も要求の範囲までに抑える
	///
	/// # 引数
	/// - `segment`: 断片の番号
	/// - `start`: 断片のファイルの中の開始バイト
	/// - `end`: 断片のファイルの中の終了バイト (含まない)。`start < end` であること
	///
	/// # エラー
	/// `Forbidden`、`Status`、`Request`、`Timeout`、`Length`、`SegmentLengthChanged`、
	/// `Source` (`HlsError`。許可の外の URL、転送された、`Content-Range` が読めない・範囲が違う)
	///
	/// # 例
	/// `let data = self.fetch_range(3, 1200, 5296).await?;`
	async fn fetch_range(&self, segment: usize, start: u64, end: u64) -> Result<Bytes, ChunkError> {
		let sources = self.sources.load_full();
		let (Some(url), Some(indexed)) = (
			self.url_in(&sources, segment),
			self.index.segments().get(segment),
		) else {
			return Err(HlsError::UnexpectedShape("segment out of range").into());
		};
		if !self.hls.policy.allows(url) {
			return Err(HlsError::HostNotAllowed.into());
		}
		let check = SegmentRange {
			url,
			segment,
			start,
			end,
			file_len: indexed.file_len(),
		};
		fetch_range_once(
			self.client.get(url.clone()),
			start,
			end,
			self.chunk.fetch_timeout,
			&check,
		)
		.await
	}

	/// 仮想のファイルの範囲を、断片の番号とそのファイルの中の範囲に直す。
	///
	/// - 位置は `payload_start() + 中身の中の位置`。`moof` + `mdat` の組が複数ある断片 (暗号化した断片だけ) では、
	///   中身は組の中身をつないだもので、ファイルの中の位置と一致しない (丸ごと取って解いた中身から切り出すため問題ない)
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト
	/// - `end`: 仮想のファイルの終了バイト (含まない)
	///
	/// # 戻り値
	/// (断片の番号, 開始バイト, 終了バイト (含まない))。範囲が空、または 1 つの断片の中身に収まらなければ None
	///
	/// # エラー
	/// なし (直せない範囲は None で表す)
	///
	/// # 例
	/// `let (segment, start, end) = self.file_range(vstart, vend)?;`
	fn file_range(&self, start: u64, end: u64) -> Option<(usize, u64, u64)> {
		let segment = self.segment_at(start)?;
		let indexed = self.index.segments().get(segment)?;
		let payload_end = indexed
			.virtual_offset()
			.saturating_add(indexed.payload_len());
		if end <= start || end > payload_end {
			return None;
		}
		let file_start = indexed
			.payload_start()
			.checked_add(start - indexed.virtual_offset())?;
		let file_end = file_start.checked_add(end - start)?;
		Some((segment, file_start, file_end))
	}
}

/// 断片のファイルの範囲の要求の、応答の確かめ方。`fetch_range_once` に渡す。
///
/// - 応答の URL が要求の URL と違えば (転送をたどる client で転送された) `HostNotAllowed`
/// - 206 だけを受け付ける (200 は受けない)
/// - `Content-Range` が無い・読めない (全長が `*` を含む) なら `UnexpectedShape`、
///   全長が目録の断片の全長と違えば `SegmentLengthChanged`、開始・終了が要求と違えば `UnexpectedShape`
struct SegmentRange<'a> {
	url: &'a Url,
	segment: usize,
	start: u64,
	end: u64,
	file_len: u64,
}

impl RangeCheck for SegmentRange<'_> {
	/// 応答の URL が要求の URL と同じことを確かめる。
	fn check_origin(&self, response: &reqwest::Response) -> Result<(), ChunkError> {
		if response.url() != self.url {
			return Err(HlsError::HostNotAllowed.into());
		}
		Ok(())
	}

	/// 全長、開始・終了の順に `Content-Range` を確かめる。
	fn check_content_range(&self, headers: &reqwest::header::HeaderMap) -> Result<(), ChunkError> {
		let (range_start, range_end, total) = headers
			.get(CONTENT_RANGE)
			.and_then(|value| value.to_str().ok())
			.and_then(parse_content_range)
			.ok_or_else(|| ChunkError::from(HlsError::UnexpectedShape("invalid Content-Range")))?;
		if total != self.file_len {
			return Err(ChunkError::SegmentLengthChanged {
				segment: self.segment,
				old: self.file_len,
				new: total,
			});
		}
		if range_start != self.start || range_end.saturating_add(1) != self.end {
			return Err(HlsError::UnexpectedShape("unexpected Content-Range").into());
		}
		Ok(())
	}
}

/// 読み取り位置が断片の中身の外 (目録の隙間) にあるときの失敗。
///
/// # 例
/// `return Err(outside_payload());`
fn outside_payload() -> ChunkError {
	HlsError::UnexpectedShape("position outside segment payload").into()
}

impl RangeBackend for HlsBackend {
	/// (断片の番号, 断片のファイルの中の開始バイト, 終了バイト (含まない))
	type Target = (usize, u64, u64);

	const TEXTS: RangeTexts = RangeTexts {
		early_refresh_failed: "期限前の一覧の取り直しに失敗しました。今の URL を使い続けます",
		read_cancelled: "取り消した HLS の入力の読み取りを終えます",
		read_failed: "HLS の入力の読み取りに失敗しました",
		empty: "中身の無い HLS の目録は再生できません",
	};

	/// 曲の識別子を返す。
	///
	/// # 例
	/// `let key = backend.key();`
	fn key(&self) -> &TrackKey {
		&self.key
	}

	/// チャンク取得の設定 (`available_at` の待ちを外したもの) を返す。
	///
	/// # 例
	/// `let config = backend.config();`
	fn config(&self) -> &ChunkConfig {
		&self.chunk
	}

	/// 全長 (`HlsIndex::total_len`) を返す。
	///
	/// # 例
	/// `let total = backend.total_len();`
	fn total_len(&self) -> u64 {
		self.index.total_len()
	}

	/// 組み直した見出し (`HlsIndex::head`) を返す。読み取りはメモリから返す。
	///
	/// # 例
	/// `let head = backend.head();`
	fn head(&self) -> &[u8] {
		self.index.head()
	}

	/// 取得量の分を取り、断片の中身の終わりで切る。
	///
	/// - 暗号化した目録では、取得量によらず断片の中身の終わりまで取る (断片を丸ごと解くため)
	/// - 断片の終わりに届いたバッファの次は、次の断片の中身の先頭 (仮想のファイルでは続きの位置)
	///
	/// # エラー
	/// `start` が断片の中身の外なら `Source` (`HlsError::UnexpectedShape`)
	///
	/// # 例
	/// `let end = backend.chunk_end(start, size)?;`
	fn chunk_end(&self, start: u64, size: u64) -> Result<u64, ChunkError> {
		let segment_end = self.segment_end(start).ok_or_else(outside_payload)?;
		if self.is_encrypted() {
			return Ok(segment_end);
		}
		Ok(start.saturating_add(size).min(segment_end))
	}

	/// 位置を読むために待つ取得の開始バイトを返す。
	///
	/// - 暗号化した目録では、位置を含む断片の中身の先頭 (断片を丸ごと解くため)
	/// - それ以外は、位置を含む断片の中身の先頭から数えた取得量の境界の開始バイト
	///
	/// # エラー
	/// 位置が断片の中身の外なら `Source` (`HlsError::UnexpectedShape`)
	///
	/// # 例
	/// `let start = backend.blocking_start(pos, size)?;`
	fn blocking_start(&self, pos: u64, size: u64) -> Result<u64, ChunkError> {
		let segment = self
			.segment_at(pos)
			.and_then(|segment| self.index.segments().get(segment))
			.ok_or_else(outside_payload)?;
		if self.is_encrypted() {
			return Ok(segment.virtual_offset());
		}
		let offset = pos - segment.virtual_offset();
		Ok(segment.virtual_offset() + offset / size * size)
	}

	/// 仮想のファイルの範囲を、断片の番号とそのファイルの中の範囲に直す (`file_range`)。
	///
	/// # エラー
	/// 範囲が 1 つの断片の中身に収まらなければ `Source` (`HlsError::UnexpectedShape`)
	///
	/// # 例
	/// `let target = backend.locate(start, end)?;`
	fn locate(&self, start: u64, end: u64) -> Result<Self::Target, ChunkError> {
		self.file_range(start, end).ok_or_else(|| {
			ChunkError::from(HlsError::UnexpectedShape("range outside segment payload"))
		})
	}

	/// 暗号化した目録では、今の世代の解いた断片の持ち分にあれば通信せずに返す。
	///
	/// # 例
	/// `if let Some(data) = backend.cached(&target) { return Ok(data); }`
	fn cached(&self, target: &Self::Target) -> Option<Bytes> {
		if !self.is_encrypted() {
			return None;
		}
		let (segment, file_start, file_end) = *target;
		self.cached_range(segment, file_start, file_end)
	}

	/// 先読みは期限が近ければ、読み手が待つ取得は期限を過ぎていれば、取り直しが要ると判定する (`expiry_due`)。
	///
	/// # 例
	/// `if let Some(expires_at) = backend.refresh_due(prefetch) { ... }`
	fn refresh_due(&self, prefetch: bool) -> Option<i64> {
		self.expiry_due(prefetch)
	}

	/// 一覧を取り直す (`refresh_playlist`)。期限前か 403 の後かで扱いを変えない。
	///
	/// # 例
	/// `backend.refresh(false).await?;`
	async fn refresh(&self, _early: bool) -> Result<(), ChunkError> {
		self.refresh_playlist().await
	}

	/// 断片のファイルの範囲を 1 回だけ取る (`fetch_attempt`)。
	///
	/// # 例
	/// `let data = backend.fetch_once(&(3, 1200, 5296)).await?;`
	async fn fetch_once(&self, target: &Self::Target) -> Result<Bytes, ChunkError> {
		let (segment, file_start, file_end) = *target;
		self.fetch_attempt(segment, file_start, file_end).await
	}

	/// 403 を受けたことを断片の番号と位置とともに警告する。
	///
	/// # 例
	/// `backend.log_forbidden(&(3, 1200, 5296));`
	fn log_forbidden(&self, target: &Self::Target) {
		let (segment, file_start, _) = *target;
		tracing::warn!(key = %self.key.log_label(), segment, offset = file_start, "403 を受けました");
	}

	/// 試行の失敗を断片の番号と位置とともに警告する。
	///
	/// # 例
	/// `backend.log_attempt_failed(&(3, 1200, 5296), 0, &error);`
	fn log_attempt_failed(&self, target: &Self::Target, attempt: u32, error: &ChunkError) {
		let (segment, file_start, _) = *target;
		tracing::warn!(key = %self.key.log_label(), segment, offset = file_start, attempt, %error, "断片の取得に失敗しました");
	}
}

/// 目録の仮想のファイルを読むストリーム。`AsyncRead + AsyncSeek + AsyncMediaSource`。
///
/// 通常は `HlsRequest` を `Input` に変換して使う。試験では `HlsRequest::into_stream` で直接得る。
///
/// - 見出しの範囲はメモリから返し、取り消した後も読める
/// - 破棄すると取得中のタスクを中断する
pub type HlsStream = RangeStream<HlsBackend>;

/// `Input` へ変換できる遅延入力。`create_async` のたびに同じ URL 領域を共有するストリームを作る。
///
/// 呼び出し方:
/// ```ignore
/// let request = HlsRequest::new(client, stream, index, resolver, chunk, hls);
/// let failure = request.failure();
/// let input: Input = request.into();
/// ```
pub type HlsRequest = RangeRequest<HlsBackend>;

impl RangeStream<HlsBackend> {
	/// 解いて持っている断片の番号を返す。試験と診断のためのもので、再生の処理からは使わない。
	///
	/// - 暗号化しない目録では常に空
	///
	/// # 戻り値
	/// 持っている断片の番号 (古く使った順)
	///
	/// # 例
	/// `assert!(stream.decrypted_segments().len() <= 2);`
	#[doc(hidden)]
	pub fn decrypted_segments(&self) -> Vec<usize> {
		self.backend().decrypted.segments()
	}
}

impl RangeRequest<HlsBackend> {
	/// 入力を作る。通信はまだ行わない。
	///
	/// # 引数
	/// - `client`: HTTP のクライアント。転送をたどらない設定 (`redirect::Policy::none()`) にする
	/// - `stream`: 解決結果。取り直しに `key` と `format_id` を使う (`url` の一覧の URL は使わない)。
	///   暗号化した目録では `hls_cookie` を断片の要求に付ける (目録を作ったときと同じ解決結果を渡す)
	/// - `index`: 断片の目録 (`build_index` で作ったもの)。鍵を持てば断片を丸ごと取って解く読み方にする
	/// - `refresher`: 一覧の URL の取り直しに使う
	/// - `chunk`: チャンク取得の設定 (`ChunkedRequest` と同じもの)。`available_at` を扱わないため、
	///   取り直しの上限からその待ちの分を外して使う (`ChunkConfig::without_available_wait`)
	/// - `hls`: 一覧の取り直しの設定
	///
	/// # 例
	/// `let request = HlsRequest::new(client, stream, index, resolver, chunk, hls);`
	pub fn new(
		client: Client,
		stream: ResolvedStream,
		index: Arc<HlsIndex>,
		refresher: Arc<dyn UrlRefresher>,
		chunk: ChunkConfig,
		hls: HlsRefreshConfig,
	) -> Self {
		let sources = SegmentSources {
			urls: None,
			expires_at: index.expires_at(),
			cipher: index.cipher().cloned(),
			cookie: stream.hls_cookie,
			generation: FIRST_GENERATION,
		};
		Self::from_backend(HlsBackend {
			client,
			key: stream.key,
			format_id: stream.format_id,
			index,
			sources: ArcSwap::from_pointee(sources),
			generations: AtomicU64::new(FIRST_GENERATION),
			decrypted: DecryptedCache::new(FIRST_GENERATION),
			refresher,
			chunk: chunk.without_available_wait(),
			hls,
			expiry: ExpiryGate::new(),
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// 世代だけを変えた取得先を作る。
	fn sources_at(generation: u64) -> SegmentSources {
		SegmentSources {
			urls: None,
			expires_at: None,
			cipher: None,
			cookie: None,
			generation,
		}
	}

	#[test]
	fn older_generation_does_not_overwrite_newer() {
		let sources = ArcSwap::from_pointee(sources_at(1));
		assert!(store_if_newer(&sources, sources_at(3)));
		assert!(!store_if_newer(&sources, sources_at(2)));
		assert_eq!(sources.load().generation, 3);
		assert!(!store_if_newer(&sources, sources_at(3)));
		assert!(store_if_newer(&sources, sources_at(4)));
		assert_eq!(sources.load().generation, 4);
	}
}

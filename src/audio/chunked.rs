//! 小さな Range 要求で読み進める Songbird の入力。
//!
//! 背景:
//! - googlevideo は大きな範囲の Range を約 35KiB/s に制限する。標準の `HttpRequest` は読み飛ばしで
//!   シークするため、長時間の曲では実用にならない
//!
//! 方式:
//! - 読み手が待つ取得 (曲の始め、シークの直後、先読みの取りこぼし) は `initial_chunk_size` 単位
//!   (その境界に揃える) で取得し、先読みは `chunk_size` で取得する。メモリから返し、長時間の接続を持たない。
//!   最初の音までに受け切る量を減らすため (開発機の計測で、1MiB に比べ 256KiB は最初のパケットまでが約 13〜30ms 短い)
//! - 現在のチャンクを半分読んだら次のチャンクを先読みする。1 トラックのメモリは約 2 チャンク
//! - 再試行はこの入力の内部で完結させる。`AsyncAdapterSink::try_resume` には頼らない
//!   (`seen_bytes` がシーク後に誤った位置になりうるため)
//! - URL は `ArcSwap` に持つ。期限が近いとき、403 を受けたときは `UrlRefresher` で取り直す。
//!   取り直しの上限は `refresh_timeout` (ワーカーの応答の上限に、全長を取る前の `available_at` の待ちの上限を足す)。
//!   期限が近いときの取り直しは先読みのときに別のタスクで行い、先読みは待たずに今の URL で取る
//! - 接続の待ちの間に取り始めた最初のチャンク (`first_chunk::FirstChunk`) を渡されたら、最初の取得は
//!   範囲が合えば要求の代わりにその結果を使う (`with_first_chunk`)
//! - 解決結果の `available_at` (YouTube が URL を 403 で拒む期間の終わり) までは取得を始めない。
//!   待つのは取得の前で、読み手と先読みのどちらが先でも同じ時刻まで待つ。上限は `available_wait_max`。
//!   403 での取り直しで `available_at` が得られたら、次の取得の前に同じく待つ
//! - 期限前の取り直しで得た URL の `available_at` が先なら、その時刻まで今の URL を使い続け、
//!   時刻が来てから差し替える (まだ使える URL を捨てて取得を止めないため)
//! - 取り直しで全長が変わったらバイト位置が使えないため、入力を失敗させる。
//!   206 の応答の `Content-Range` の開始・終了、分かれば全長が要求と違うときも同じく失敗させる
//! - 再試行するのは一時的な失敗 (送信・受信の失敗、時間切れ、5xx、429) だけ。恒久的な 4xx、
//!   全長の変化、取り直しの失敗はその場で入力を失敗させる (`ChunkError::is_transient`)。
//!   再試行の前の待ちは 0.5・1・2 秒…と延ばす (`retry_delay`)
//! - 曲を止めたら `ChunkCancel` で取り消す。進行中の取得・`available_at` の待ち・取り直しを打ち切り、
//!   同期で読んでいるミキサーをすぐに解放する。取り消しは失敗として記録しない
//! - 読み取りの失敗は `ChunkFailure` に記録する。`AsyncAdapterStream` は読み取りのエラーを
//!   トラックの終端と区別しないため、音声バックエンドがトラックの終了時にこれを見て失敗か終端かを判別し、
//!   失敗ならアクターへ `AudioEvent::TrackFailed` を送る (アクターは `ChunkFailure` を見ない)
//! - URL には署名とクライアントの IP が入るため、ログにもエラーにも URL を出さない
//! - 読み取り・先読み・再試行・取り消し・失敗の記録は `ranged::RangeStream` が行い、HLS の入力と共有する。
//!   ここに置くのは、この取得先に固有の部分 (`ChunkedBackend`) だけ
//! - 設定・エラー・取り消し・失敗の記録の型は `ranged` に置き、HLS の入力と共有する。外からはここから使う
//!
//! 注意:
//! - ロックは持たない。URL の差し替えは `ArcSwap` で行う
//!
//! 呼び出し方:
//! ```ignore
//! let config = ChunkConfig::from_config(&cfg);
//! let request = ChunkedRequest::new(client, stream, resolver, config);
//! let failure = request.failure(); // バックエンドがトラックの終了時に failure.get() を見る
//! let cancel = request.cancel_handle(); // 曲を止めるときに cancel.cancel()
//! let input: Input = request.into();
//! ```

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::Bytes;
use reqwest::header::{HeaderMap, CONTENT_RANGE};
use reqwest::Client;
use tokio::time::{sleep, timeout};

use crate::audio::first_chunk::FirstChunk;
use crate::audio::ranged::{
	fetch_range_once, header_map, parse_content_range, ExpiryGate, RangeBackend, RangeCheck,
	RangeRequest, RangeStream, RangeTexts,
};
use crate::db::now_secs;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};

pub use crate::audio::ranged::{
	retry_delay, ChunkCancel, ChunkConfig, ChunkError, ChunkFailure, InFlight, SourceError,
	UrlRefresher, EXPIRY_RECHECK_INTERVAL, PREFETCH_RESTART_MAX,
};

/// チャンク単位で読むストリーム。`AsyncRead + AsyncSeek + AsyncMediaSource`。
///
/// 通常は `ChunkedRequest` を `Input` に変換して使う。試験では `ChunkedRequest::into_stream` で直接得る。
///
/// - 破棄すると取得中のタスクを中断する
pub type ChunkedStream = RangeStream<ChunkedBackend>;

/// `Input` へ変換できる遅延入力。`create_async` のたびに同じ URL 領域を共有するストリームを作る。
///
/// 呼び出し方:
/// ```ignore
/// let request = ChunkedRequest::new(client, stream, resolver, ChunkConfig::from_config(&cfg));
/// let failure = request.failure();
/// let input: Input = request.into();
/// ```
pub type ChunkedRequest = RangeRequest<ChunkedBackend>;

/// 現在時刻 (UNIX ミリ秒)。時計が UNIX 時刻より前なら 0。
fn now_millis() -> i64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.ok()
		.and_then(|d| i64::try_from(d.as_millis()).ok())
		.unwrap_or(0)
}

/// `available_at` から、取得を始めてよい時刻 (UNIX ミリ秒) を求める。
///
/// # 引数
/// - `available_at`: 解決結果の利用開始時刻 (UNIX 秒)。None は待たない
/// - `wait_max`: 今から待つ時間の上限
///
/// # 戻り値
/// `min(available_at, 今 + wait_max)` のミリ秒。待たないときは 0
///
/// # 例
/// `let ready = ready_at_ms(stream.available_at, Duration::from_secs(60));`
fn ready_at_ms(available_at: Option<i64>, wait_max: Duration) -> i64 {
	let Some(available_at) = available_at else {
		return 0;
	};
	let cap = now_millis().saturating_add(i64::try_from(wait_max.as_millis()).unwrap_or(i64::MAX));
	available_at.saturating_mul(1000).min(cap)
}

/// 取得先。取り直すたびに丸ごと差し替える。
struct Source {
	url: String,
	headers: HeaderMap,
	expires_at: Option<i64>,
}

impl Source {
	/// 解決結果から作る。
	///
	/// - 不正なヘッダー名・値は警告して捨てる (要求全体を失敗させないため)
	///
	/// # 例
	/// `let source = Source::from_stream(&stream);`
	fn from_stream(stream: &ResolvedStream) -> Self {
		Self {
			url: stream.url.clone(),
			headers: header_map(&stream.http_headers),
			expires_at: stream.expires_at,
		}
	}
}

/// 期限前の取り直しで得たが、`available_at` が来るまで使わない取得先。
struct PendingSource {
	source: Arc<Source>,
	/// 差し替えてよい時刻 (UNIX ミリ秒)。`available_at` を上限で抑えた値
	ready_at_ms: i64,
}

/// 1 つの URL のファイルを Range で読む取得先。`ChunkedStream` の中で使う。
///
/// - 仮想のファイルは URL のファイルそのもの (見出しは無い)。全長は解決結果の `filesize`
/// - 1 回の取得の範囲は、開始から取得量の分 (全長で切る)。読み手が待つ取得は取得量の境界に揃える
/// - `available_at` の待ち、期限前の取り直しで得た URL を時刻まで預けること、全長の変化の検知はここで行う
pub struct ChunkedBackend {
	client: Client,
	source: ArcSwap<Source>,
	key: TrackKey,
	format_id: String,
	filesize: u64,
	refresher: Arc<dyn UrlRefresher>,
	config: ChunkConfig,
	/// 期限前の取り直しを `expiry_recheck_interval` に 1 回ずつ許す門
	expiry: ExpiryGate,
	/// これより前は取得を始めない時刻 (UNIX ミリ秒)。0 以下は待たない。`available_at` を上限で抑えた値
	ready_at_ms: AtomicI64,
	/// 期限前の取り直しで得た、まだ使えない取得先
	pending_source: ArcSwapOption<PendingSource>,
	/// 接続の待ちの間に取り始めた、最初のチャンク。最初の取得が 1 回だけ使う
	first_chunk: Mutex<Option<FirstChunk>>,
}

impl ChunkedBackend {
	/// 期限前の取り直しが要るかを判定する。要るときは次の確認を `expiry_recheck_interval` 後に延ばす。
	///
	/// # 戻り値
	/// 取り直すべきなら今の URL の期限 (UNIX 秒)。期限が不明 (None)、余裕がある、
	/// 前回の試みから間が無い、取り直した取得先を預けているときは None
	/// (預けた取得先を新しい結果で上書きし続けると、差し替えが起きないまま今の URL の期限を迎えるため)
	///
	/// # 例
	/// `if let Some(expires_at) = self.early_refresh_due() { ... }`
	fn early_refresh_due(&self) -> Option<i64> {
		if self.pending_source.load().is_some() {
			return None;
		}
		self.expiry.due(
			self.source.load().expires_at,
			self.config.refresh_margin,
			self.config.expiry_recheck_interval,
		)
	}

	/// URL を取り直して差し替える。
	///
	/// - `UrlRefresher` の呼び出しを `refresh_timeout` で打ち切る
	/// - `early` (期限前の取り直し) で、新しい結果の `available_at` がまだ先なら差し替えずに預け、
	///   今の URL を使い続ける。差し替えは `promote_pending_source` が時刻の到来後に行う
	/// - それ以外 (403 を受けたとき) はすぐに差し替え、次の取得の前に `available_at` まで待たせる。
	///   預けていた取得先は捨てる
	///
	/// # 引数
	/// - `early`: 期限前の取り直しか
	///
	/// # エラー
	/// - `Refresh`: `UrlRefresher` の失敗。打ち切りは `Refresh(ResolveError::Timeout)`
	/// - `FilesizeChanged`: 全長が最初と違う。URL は差し替えない
	///
	/// # 例
	/// `self.refresh_url(false).await?;`
	async fn refresh_url(&self, early: bool) -> Result<(), ChunkError> {
		let fresh = timeout(
			self.config.refresh_timeout,
			self.refresher.refresh(&self.key, &self.format_id),
		)
		.await
		.map_err(|_| ChunkError::Refresh(ResolveError::Timeout))?
		.map_err(ChunkError::Refresh)?;
		if fresh.filesize != self.filesize {
			return Err(ChunkError::FilesizeChanged {
				old: self.filesize,
				new: fresh.filesize,
			});
		}
		let ready = ready_at_ms(fresh.available_at, self.config.available_wait_max);
		let source = Source::from_stream(&fresh);
		if early && ready > now_millis() {
			self.pending_source.store(Some(Arc::new(PendingSource {
				source: Arc::new(source),
				ready_at_ms: ready,
			})));
			tracing::info!(
				key = %self.key.log_label(),
				wait_ms = ready.saturating_sub(now_millis()),
				"取り直した URL は available_at まで使えないため、それまで今の URL を使います"
			);
			return Ok(());
		}
		self.pending_source.store(None);
		self.source.store(Arc::new(source));
		self.ready_at_ms.store(ready, Ordering::Relaxed);
		tracing::info!(key = %self.key.log_label(), "ストリームの URL を取り直しました");
		Ok(())
	}

	/// 預けていた取得先を、時刻が来ていれば今の取得先にする。
	///
	/// - 差し替えるのは `available_at` (を上限で抑えた時刻) を過ぎたとき、または今の URL が期限を過ぎたとき。
	///   後者では差し替えた上で `wait_until_available` が時刻まで待たせる
	/// - 預けていなければ何もしない
	///
	/// # 例
	/// `self.promote_pending_source();`
	fn promote_pending_source(&self) {
		let Some(pending) = self.pending_source.load_full() else {
			return;
		};
		let expired = self
			.source
			.load()
			.expires_at
			.is_some_and(|expires_at| now_secs() >= expires_at);
		if now_millis() < pending.ready_at_ms && !expired {
			return;
		}
		// 並んで呼ばれても 1 回だけ差し替える
		let Some(taken) = self.pending_source.swap(None) else {
			return;
		};
		self.source.store(Arc::clone(&taken.source));
		self.ready_at_ms.store(taken.ready_at_ms, Ordering::Relaxed);
		tracing::info!(key = %self.key.log_label(), "預けていた URL に差し替えました");
	}

	/// `available_at` (を上限で抑えた時刻) まで待つ。過ぎていれば何もしない。
	///
	/// - 時刻は絶対値で持つため、読み手と先読みが並んで呼んでも同じ時刻に再開し、後の呼び出しは待たない
	/// - 待ちは `fetch_timeout` に含めない (取得の前に行う)
	///
	/// # 例
	/// `self.wait_until_available().await;`
	async fn wait_until_available(&self) {
		let ready = self.ready_at_ms.load(Ordering::Relaxed);
		if ready <= 0 {
			return;
		}
		let remaining = ready.saturating_sub(now_millis());
		let Ok(wait_ms) = u64::try_from(remaining) else {
			return;
		};
		if wait_ms == 0 {
			return;
		}
		tracing::info!(key = %self.key.log_label(), wait_ms, "available_at まで待ちます");
		sleep(Duration::from_millis(wait_ms)).await;
	}

	/// 範囲を今の URL へ 1 回だけ要求する (`fetch_file_range`)。
	///
	/// # 引数
	/// - `start`: 開始バイト
	/// - `end`: 終了バイト (終端を含まない)。`start < end` であること
	///
	/// # エラー
	/// `fetch_file_range` のエラー
	///
	/// # 例
	/// `let data = self.fetch_range(0, 1024).await?;`
	async fn fetch_range(&self, start: u64, end: u64) -> Result<Bytes, ChunkError> {
		let source = self.source.load_full();
		fetch_file_range(
			&self.client,
			&source.url,
			&source.headers,
			FileRange {
				start,
				end,
				filesize: self.filesize,
			},
			self.config.fetch_timeout,
		)
		.await
	}

	/// 預けた最初のチャンクが範囲に合えば、その取得の結果を返す。取得中なら終わりを待つ。
	///
	/// - 使うのは開始が 0 で、終わりが預けた範囲と同じ取得だけ。合わなければ捨てる (取得も止まる)
	/// - 1 回だけ使う (取り出した後は持たない)。結果が失敗なら、その失敗をこの試行の失敗として返す
	///   (403 なら取り直しの手順に乗る。一時的な失敗は `fetch_once` がすぐに取り直す)
	/// - 取得のタスクが結果を残さずに終わっていたら None (通常の取得に任せる)
	///
	/// # 引数
	/// - `start`: 開始バイト
	/// - `end`: 終了バイト (含まない)
	///
	/// # 戻り値
	/// 預けた取得の結果。使える預けが無ければ None
	///
	/// # 例
	/// `if let Some(result) = self.take_first_chunk(0, end).await { return result; }`
	async fn take_first_chunk(&self, start: u64, end: u64) -> Option<Result<Bytes, ChunkError>> {
		if start != 0 {
			return None;
		}
		let first = {
			let mut slot = self
				.first_chunk
				.lock()
				.unwrap_or_else(PoisonError::into_inner);
			slot.take()
		}?;
		if first.end() != end {
			tracing::debug!(key = %self.key.log_label(), "最初のチャンクの範囲が違うため、預けた取得を使いません");
			return None;
		}
		let began = Instant::now();
		let result = first.wait().await?;
		tracing::info!(
			key = %self.key.log_label(),
			waited_ms = began.elapsed().as_millis(),
			ok = result.is_ok(),
			"接続の待ちの間に取り始めた最初のチャンクを使います"
		);
		Some(result)
	}
}

/// 1 つの URL のファイルの範囲。`fetch_file_range` の応答の確かめに使う。
#[derive(Debug, Clone, Copy)]
pub(crate) struct FileRange {
	/// 開始バイト
	pub start: u64,
	/// 終了バイト (含まない)。`start < end` であること
	pub end: u64,
	/// 解決結果の全長
	pub filesize: u64,
}

impl RangeCheck for FileRange {
	/// 範囲がファイル全体のときだけ 200 を受け付ける。
	fn accepts_full(&self) -> bool {
		self.start == 0 && self.end == self.filesize
	}

	/// `Content-Range` の開始・終了が要求と同じで、全長が分かればそれが `filesize` と同じことを確かめる
	/// (`check_content_range`)。
	fn check_content_range(&self, headers: &HeaderMap) -> Result<(), ChunkError> {
		check_content_range(headers, self.start, self.end, self.filesize)
	}
}

/// 1 つの URL のファイルの範囲を Range 要求で 1 回だけ取る。チャンクの入力と、接続の待ちの間の最初のチャンクの取得が使う。
///
/// - 206 だけを受け付ける。200 は範囲がファイル全体のときだけ受け付ける
/// - 206 では `Content-Range` の開始・終了が要求と同じで、全長が分かればそれが `filesize` と同じことを確かめる
///   (位置の違う範囲を返す配信元から、壊れた音を流さないため)
/// - 本文を読む前に `Content-Length` を確かめ、読む量も要求の範囲までに抑える
/// - 送信から本文の読み終わりまでを `fetch_timeout` で打ち切る
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 取得先の URL (ログにもエラーにも出さない)
/// - `headers`: 要求に付けるヘッダー
/// - `range`: 範囲と全長
/// - `fetch_timeout`: 1 回の要求の上限
///
/// # 戻り値
/// 範囲のバイト列 (長さは `end - start`)
///
/// # エラー
/// `Forbidden`、`Status`、`Request`、`Timeout`、`Length`、`ContentRange`
///
/// # 例
/// `let data = fetch_file_range(&client, &url, &headers, FileRange { start: 0, end: 1024, filesize }, timeout).await?;`
pub(crate) async fn fetch_file_range(
	client: &Client,
	url: &str,
	headers: &HeaderMap,
	range: FileRange,
	fetch_timeout: Duration,
) -> Result<Bytes, ChunkError> {
	let request = client.get(url).headers(headers.clone());
	fetch_range_once(request, range.start, range.end, fetch_timeout, &range).await
}

impl RangeBackend for ChunkedBackend {
	/// (開始バイト, 終了バイト (含まない))。URL のファイルの位置は仮想のファイルの位置と同じ
	type Target = (u64, u64);

	const TEXTS: RangeTexts = RangeTexts {
		early_refresh_failed: "期限前の URL の取り直しに失敗しました。今の URL を使い続けます",
		read_cancelled: "取り消したチャンク入力の読み取りを終えます",
		read_failed: "チャンク入力の読み取りに失敗しました",
		empty: "全長 0 のストリームは再生できません",
	};

	/// 曲の識別子を返す。
	///
	/// # 例
	/// `let key = backend.key();`
	fn key(&self) -> &TrackKey {
		&self.key
	}

	/// チャンク取得の設定を返す。
	///
	/// # 例
	/// `let config = backend.config();`
	fn config(&self) -> &ChunkConfig {
		&self.config
	}

	/// 全長 (解決結果の `filesize`) を返す。
	///
	/// # 例
	/// `let total = backend.total_len();`
	fn total_len(&self) -> u64 {
		self.filesize
	}

	/// 開始から取得量の分を取る。全長で切る。
	///
	/// # 戻り値
	/// `min(start + size, filesize)`。失敗しない
	///
	/// # 例
	/// `let end = backend.chunk_end(start, size)?;`
	fn chunk_end(&self, start: u64, size: u64) -> Result<u64, ChunkError> {
		Ok(start.saturating_add(size).min(self.filesize))
	}

	/// 位置を含む、取得量の境界の開始バイトを返す。
	///
	/// # 戻り値
	/// `pos / size * size`。失敗しない
	///
	/// # 例
	/// `let start = backend.blocking_start(pos, size)?;`
	fn blocking_start(&self, pos: u64, size: u64) -> Result<u64, ChunkError> {
		Ok(pos / size * size)
	}

	/// 範囲をそのまま要求の範囲にする。
	///
	/// # 例
	/// `let target = backend.locate(start, end)?;`
	fn locate(&self, start: u64, end: u64) -> Result<Self::Target, ChunkError> {
		Ok((start, end))
	}

	/// 預けた取得先の時刻が来ていれば先に差し替え、先読みだけ期限前の取り直しを判定する。
	///
	/// - 差し替えを先に行うのは、差し替えた後の URL の期限で取り直しを判定するため
	/// - 読み手が待つ取得 (再生の開始、シーク、先読みに追いついたとき) では期限前の取り直しをしない。
	///   まだ使える URL で先に取り、取り直し (ワーカーの解決) の分だけ音を遅らせないため。
	///   続く先読みが取り直す。期限を過ぎた URL は 403 の経路で取り直す
	///
	/// # 例
	/// `if let Some(expires_at) = backend.refresh_due(true) { ... }`
	fn refresh_due(&self, prefetch: bool) -> Option<i64> {
		self.promote_pending_source();
		prefetch.then(|| self.early_refresh_due()).flatten()
	}

	/// URL を取り直す (`refresh_url`)。
	///
	/// # 例
	/// `backend.refresh(false).await?;`
	async fn refresh(&self, early: bool) -> Result<(), ChunkError> {
		self.refresh_url(early).await
	}

	/// 預けた取得先の時刻が来ていれば差し替え、`available_at` まで待つ。
	///
	/// # 例
	/// `backend.before_fetch().await;`
	async fn before_fetch(&self) {
		self.promote_pending_source();
		self.wait_until_available().await;
	}

	/// 範囲を 1 回だけ要求する (`fetch_range`)。預けた最初のチャンクが範囲に合えば、要求せずにその結果を使う。
	///
	/// - 預けた取得が一時的に失敗していれば、その場で要求する
	///
	/// # 例
	/// `let data = backend.fetch_once(&(0, 1024)).await?;`
	async fn fetch_once(&self, target: &Self::Target) -> Result<Bytes, ChunkError> {
		let (start, end) = *target;
		match self.take_first_chunk(start, end).await {
			// 先に終わっていた取得の一時的な失敗。間隔を置かずに取る (429 は続けて要求しない)
			Some(Err(error))
				if error.is_transient() && !matches!(error, ChunkError::Status(429)) => {}
			Some(result) => return result,
			None => {}
		}
		self.fetch_range(start, end).await
	}

	/// 403 を受けたことを開始バイトとともに警告する。
	///
	/// # 例
	/// `backend.log_forbidden(&(0, 1024));`
	fn log_forbidden(&self, target: &Self::Target) {
		let (start, _) = *target;
		tracing::warn!(key = %self.key.log_label(), start, "403 を受けました");
	}

	/// 試行の失敗を開始バイトとともに警告する。
	///
	/// # 例
	/// `backend.log_attempt_failed(&(0, 1024), 0, &error);`
	fn log_attempt_failed(&self, target: &Self::Target, attempt: u32, error: &ChunkError) {
		let (start, _) = *target;
		tracing::warn!(key = %self.key.log_label(), start, attempt, %error, "チャンクの取得に失敗しました");
	}
}

/// 206 の応答の `Content-Range` が要求の範囲と合うかを確かめる。
///
/// - 開始と終了 (含む) が要求と同じであること。全長は `*` (不明) なら確かめず、数なら `filesize` と同じであること
///
/// # 引数
/// - `headers`: 応答のヘッダー
/// - `start`: 要求の開始バイト
/// - `end`: 要求の終了バイト (含まない)。`start < end` であること
/// - `filesize`: 解決結果の全長
///
/// # エラー
/// `ContentRange`。理由は `"missing"` (無い・読めない)、`"range"` (開始か終了が違う)、`"total"` (全長が違う)
///
/// # 例
/// `check_content_range(response.headers(), 0, 1024, filesize)?;`
fn check_content_range(
	headers: &HeaderMap,
	start: u64,
	end: u64,
	filesize: u64,
) -> Result<(), ChunkError> {
	let (range_start, range_end, total) = headers
		.get(CONTENT_RANGE)
		.and_then(|value| value.to_str().ok())
		.and_then(parse_content_range)
		.ok_or(ChunkError::ContentRange("missing"))?;
	if range_start != start || range_end.saturating_add(1) != end {
		return Err(ChunkError::ContentRange("range"));
	}
	if total.is_some_and(|total| total != filesize) {
		return Err(ChunkError::ContentRange("total"));
	}
	Ok(())
}

impl RangeRequest<ChunkedBackend> {
	/// 入力を作る。通信はまだ行わない。
	///
	/// # 引数
	/// - `client`: 共有の HTTP クライアント
	/// - `stream`: 解決結果。`filesize` は正確な全長であること
	/// - `refresher`: URL の取り直しに使う (`CachedResolver` など)
	/// - `config`: チャンク取得の設定
	///
	/// # 例
	/// `let request = ChunkedRequest::new(client, stream, resolver, config);`
	pub fn new(
		client: Client,
		stream: ResolvedStream,
		refresher: Arc<dyn UrlRefresher>,
		config: ChunkConfig,
	) -> Self {
		let ready = ready_at_ms(stream.available_at, config.available_wait_max);
		Self::from_backend(ChunkedBackend {
			client,
			source: ArcSwap::from_pointee(Source::from_stream(&stream)),
			key: stream.key,
			format_id: stream.format_id,
			filesize: stream.filesize,
			refresher,
			config,
			expiry: ExpiryGate::new(),
			ready_at_ms: AtomicI64::new(ready),
			pending_source: ArcSwapOption::empty(),
			first_chunk: Mutex::new(None),
		})
	}

	/// 接続の待ちの間に取り始めた最初のチャンクを渡す。最初の取得 (開始 0) が、範囲が合えば要求の代わりに使う。
	///
	/// - None なら何もしない (通常の取得のまま)
	/// - `FirstChunk::spawn` に渡した解決結果と設定は、この入力と同じものであること (範囲が合わなければ使わない)
	///
	/// # 引数
	/// - `first`: 預けていた最初のチャンクの取得
	///
	/// # 戻り値
	/// 渡した入力
	///
	/// # 例
	/// `let request = ChunkedRequest::new(client, stream, resolver, config).with_first_chunk(first);`
	pub fn with_first_chunk(self, first: Option<FirstChunk>) -> Self {
		if first.is_some() {
			*self
				.backend()
				.first_chunk
				.lock()
				.unwrap_or_else(PoisonError::into_inner) = first;
		}
		self
	}
}

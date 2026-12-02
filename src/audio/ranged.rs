//! Range 要求で読む入力 (`chunked`・`hls`) と予備の入力 (`pipe`) が共有する型と小さな部品。
//!
//! - 取得の設定 (`ChunkConfig`)、エラー (`ChunkError`)、取り消し (`ChunkCancel`)、失敗の記録 (`ChunkFailure`)、
//!   URL の取り直しの口 (`UrlRefresher`) を持つ
//! - 期限の前の取り直しの判定 (`ExpiryGate`)、本文の読み取り (`read_exact_body`)、
//!   `Content-Range` の読み取り (`parse_content_range`) を持つ
//! - 取得先に固有の失敗は `SourceError` に包む。この層は取得先の型 (HLS など) を知らない
//! - 外からは `chunked` の再輸出 (`crate::audio::chunked::ChunkError` など) で使う
//!
//! 呼び出し方:
//! ```ignore
//! use crate::audio::ranged::{ChunkConfig, ChunkError, ExpiryGate};
//! let gate = ExpiryGate::new();
//! if let Some(expires_at) = gate.due(expires, margin, interval) { /* 取り直す */ }
//! ```

use std::error::Error as StdError;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use reqwest::StatusCode;
use tokio::sync::watch;

use crate::config::Config;
use crate::db::now_secs;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};
use crate::resolver::cached::CachedResolver;
use crate::resolver::Resolver;

/// 再試行の前に待つ時間。設定項目に無いため固定値にする。
pub(crate) const RETRY_DELAY: Duration = Duration::from_millis(500);
/// 期限前の取り直しを試みた後、次に期限を確認するまでの間隔。設定項目に無いため固定値にする。
/// 取り直した期限がまだ余裕の内側でも、チャンクごとに取り直さないようにする。
pub const EXPIRY_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
/// アダプター (`AsyncAdapterStream`) のリングバッファの大きさ。
/// - ミキサーはリングから同期で読む。取得 (再試行・URL の取り直し) の待ちがリングの残りの再生時間を超えると、
///   ミキサーが読み取りで止まる
/// - 64KiB (Songbird 標準の `HttpRequest` と同じ値) は Opus 160kbps で約 3 秒しかなく、
///   ワーカーの解決を伴う取り直しの待ちで尽きる。256KiB で約 13 秒にする (1 曲あたりのメモリの増加は 192KiB)
pub(crate) const ADAPTER_BUFFER: usize = 256 * 1024;
/// 現在のチャンクのこの割合 (分子 / 分母) まで読んだら次を先読みする。
/// 読み取りのたびに参照するホットパスのため固定値にする。
pub(crate) const PREFETCH_NUMERATOR: u64 = 1;
pub(crate) const PREFETCH_DENOMINATOR: u64 = 2;
/// `ChunkFailure::wait_settled` が、記録の確定 (`ChunkFailure::settling`) を待つ上限。設定項目に無いため固定値にする。
/// - 確定させる側 (PipeInput の子の終了の確認) は自分の上限 (500ms) で必ず終える。これはその側が
///   異常に遅れたときに、曲の終わりのイベントを止め続けないための守り
const SETTLE_WAIT_MAX: Duration = Duration::from_secs(1);
/// `ChunkFailure::wait_settled` が確定を確かめる間隔。待つのは PipeInput の曲の終わりだけで、回数は少ない
const SETTLE_POLL: Duration = Duration::from_millis(10);

/// 入力の中から URL を取り直す手段。実装は `CachedResolver` と、音源の種類で振り分ける `RoutingResolver`。
///
/// 呼び出し方:
/// ```ignore
/// let fresh = refresher.refresh(&key, "251").await?;
/// ```
#[async_trait]
pub trait UrlRefresher: Send + Sync {
	/// 同じ形式で URL を取り直す。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: 最初の解決で得た形式。同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果
	///
	/// # エラー
	/// 解決の失敗 (`ResolveError`)
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError>;
}

#[async_trait]
impl UrlRefresher for CachedResolver {
	/// `Resolver::refresh(key, Some(format_id))` へ委譲する。
	///
	/// # 例
	/// `let fresh = UrlRefresher::refresh(&resolver, &key, "251").await?;`
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		Resolver::refresh(self, key, Some(format_id)).await
	}
}

/// チャンク取得の設定。
#[derive(Debug, Clone)]
pub struct ChunkConfig {
	/// 先読みの 1 回の取得量 (バイト)。0 は 1 として扱う
	pub chunk_size: u64,
	/// 読み手が待つ取得の 1 回の取得量 (バイト)。0、または `chunk_size` 以上なら `chunk_size` と同じ
	pub initial_chunk_size: u64,
	/// 1 回の要求 (送信から本文の受信まで) の上限
	pub fetch_timeout: Duration,
	/// URL の取り直し (`UrlRefresher::refresh`) 1 回の上限
	pub refresh_timeout: Duration,
	/// 1 チャンクの最大試行回数。0 は 1 として扱う
	pub attempts: u32,
	/// 期限までの残りがこれ以下なら取得の前に URL を取り直す
	pub refresh_margin: Duration,
	/// 解決結果の `available_at` まで最初の取得を待つ時間の上限。ZERO は待たない
	pub available_wait_max: Duration,
	/// 期限前の取り直しを試みた後、次に期限を確認するまでの間隔。通常は `EXPIRY_RECHECK_INTERVAL`
	pub expiry_recheck_interval: Duration,
}

impl ChunkConfig {
	/// 設定から作る。
	///
	/// - 取得は `[playback]` の値を使う
	/// - 取り直しの上限は、ワーカーの応答の上限 (`worker.resolve_timeout_secs`)、
	///   解決結果の全長を確かめる取得の上限 (`playback.chunk_fetch_timeout_secs`)、
	///   全長を取る前の `available_at` の待ちの上限 (`playback.available_wait_max_secs`) の和にする。
	///   取り直しはワーカーへの解決の要求で、全長が無ければ `available_at` を待ってから HTTP で確かめるため
	///
	/// # 引数
	/// - `config`: 設定全体
	///
	/// # 戻り値
	/// チャンク取得の設定
	///
	/// # 例
	/// `let config = ChunkConfig::from_config(&cfg);`
	pub fn from_config(config: &Config) -> Self {
		let playback = &config.playback;
		Self {
			chunk_size: playback.chunk_size_bytes,
			initial_chunk_size: playback.initial_chunk_size_bytes,
			fetch_timeout: Duration::from_secs(playback.chunk_fetch_timeout_secs),
			refresh_timeout: Duration::from_secs(
				config
					.worker
					.resolve_timeout_secs
					.saturating_add(playback.chunk_fetch_timeout_secs)
					.saturating_add(playback.available_wait_max_secs),
			),
			attempts: playback.chunk_fetch_attempts,
			refresh_margin: Duration::from_secs(playback.url_refresh_margin_secs),
			available_wait_max: Duration::from_secs(playback.available_wait_max_secs),
			expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
		}
	}

	/// `available_at` を扱わない取得先 (SoundCloud の HLS など) 向けに、その待ちの分を外した設定を返す。
	///
	/// - `refresh_timeout` から `available_wait_max` を引き、`available_wait_max` を ZERO にする。
	///   `from_config` は取り直しの上限に `available_at` の待ちを足しているが、その待ちが無い取り直しには要らないため
	/// - 引いた結果が 0 になる (手で組んだ設定で `refresh_timeout` が待ちの上限以下) なら `refresh_timeout` はそのまま
	///
	/// # 戻り値
	/// 待ちの分を外した設定
	///
	/// # 例
	/// `let chunk = ChunkConfig::from_config(&cfg).without_available_wait();`
	pub fn without_available_wait(mut self) -> Self {
		if let Some(rest) = self
			.refresh_timeout
			.checked_sub(self.available_wait_max)
			.filter(|rest| !rest.is_zero())
		{
			self.refresh_timeout = rest;
		}
		self.available_wait_max = Duration::ZERO;
		self
	}
}

/// 取得先に固有の失敗 (HLS の一覧の取り直しの失敗、許可の外の URL など)。
///
/// - 文言は「<種類> の取得に失敗しました: <中の失敗の文言>」。中の失敗は `source` でたどれる
/// - 取得先の型をこの層が知らないよう、中の失敗は `dyn Error` で持つ。作るのは各取得先の `From` の実装
///
/// 呼び出し方:
/// ```ignore
/// let error = ChunkError::Source(SourceError::new("HLS", hls_error));
/// let inner = error.source().and_then(|e| e.downcast_ref::<HlsError>());
/// ```
#[derive(Debug, Clone)]
pub struct SourceError {
	/// 取得先の種類 (文言の先頭に出す)
	kind: &'static str,
	/// 中の失敗。文言に URL を含めないこと
	error: Arc<dyn StdError + Send + Sync>,
}

impl SourceError {
	/// 取得先の種類と中の失敗から作る。
	///
	/// # 引数
	/// - `kind`: 取得先の種類 (`"HLS"` など)
	/// - `error`: 中の失敗。文言に URL を含めないこと
	///
	/// # 例
	/// `let error = SourceError::new("HLS", HlsError::HostNotAllowed);`
	pub fn new<E>(kind: &'static str, error: E) -> Self
	where
		E: StdError + Send + Sync + 'static,
	{
		Self {
			kind,
			error: Arc::new(error),
		}
	}

	/// 取得先の種類。
	///
	/// # 例
	/// `assert_eq!(error.kind(), "HLS");`
	pub fn kind(&self) -> &'static str {
		self.kind
	}

	/// 中の失敗。`downcast_ref` で取得先の型に戻せる。
	///
	/// # 例
	/// `let hls = error.inner().downcast_ref::<HlsError>();`
	pub fn inner(&self) -> &(dyn StdError + Send + Sync + 'static) {
		self.error.as_ref()
	}
}

impl fmt::Display for SourceError {
	/// 「<種類> の取得に失敗しました: <中の失敗の文言>」と書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{} の取得に失敗しました: {}", self.kind, self.error)
	}
}

impl StdError for SourceError {
	/// 中の失敗を返す。
	fn source(&self) -> Option<&(dyn StdError + 'static)> {
		Some(self.error.as_ref())
	}
}

/// チャンク取得のエラー。読み取りでは `std::io::Error` に包んで返す。
///
/// 取り出し方:
/// `error.get_ref().and_then(|e| e.downcast_ref::<ChunkError>())`
#[derive(Debug, Clone, thiserror::Error)]
pub enum ChunkError {
	/// 403 を受けた (URL の失効)。
	#[error("URL が拒否されました (403)")]
	Forbidden,
	/// 403 以外の失敗の状態コード。
	#[error("HTTP の状態が不正です: {0}")]
	Status(u16),
	/// 送信または本文の受信の失敗 (切断を含む)。文言は URL を除いた reqwest のエラー。
	/// 作るときは `ChunkError::request` を使う
	#[error("取得に失敗しました: {0}")]
	Request(String),
	/// `fetch_timeout` 以内に終わらなかった。
	#[error("取得がタイムアウトしました")]
	Timeout,
	/// 本文の長さが要求の範囲と違う。
	#[error("受け取ったバイト数が違います: {got} / {expected}")]
	Length { got: u64, expected: u64 },
	/// 206 の応答の `Content-Range` が無い・読めない、または開始・終了・全長が要求と違う。
	/// 理由は短い英語の区分 (`"missing"` など)。バイト位置が使えないため再試行しない
	#[error("応答の Content-Range が要求と合いません: {0}")]
	ContentRange(&'static str),
	/// URL の取り直しに失敗した。
	#[error("URL の取り直しに失敗しました: {0}")]
	Refresh(#[source] ResolveError),
	/// 取り直した結果の全長が最初と違う。バイト位置が使えない。
	#[error("取り直しで全長が変わりました: {old} -> {new}")]
	FilesizeChanged { old: u64, new: u64 },
	/// 取得タスクが異常終了した。
	#[error("取得タスクが異常終了しました: {0}")]
	Task(String),
	/// 全長が 0。再生するものが無い (解決結果の不備)。
	#[error("ストリームの全長が 0 です")]
	Empty,
	/// 曲を止めたため取得を取り消した。失敗として記録しない。
	#[error("取得を取り消しました")]
	Cancelled,
	/// PipeInput の子 (yt-dlp) が途中で失敗した (異常終了、標準出力の読み取りの失敗)。
	#[error("yt-dlp が失敗しました: {0}")]
	Pipe(String),
	/// 取得先に固有の失敗 (HLS の一覧の取り直しの失敗、許可の外の URL、断片の応答の形の崩れなど)。文言に URL を含まない。
	#[error(transparent)]
	Source(SourceError),
	/// HLS の入力で、取り直した一覧の断片の数か長さ (`EXTINF`) が目録と違う。バイト位置が使えない。
	#[error("取り直した一覧の断片が目録と違います")]
	PlaylistChanged,
	/// HLS の入力で、断片の全長 (`Content-Range` の全長) が目録と違う。バイト位置が使えない。
	#[error("断片 {segment} の全長が変わりました: {old} -> {new}")]
	SegmentLengthChanged { segment: usize, old: u64, new: u64 },
}

impl ChunkError {
	/// reqwest のエラーから URL を除いて作る。URL には署名とクライアントの IP が入るため。
	///
	/// # 例
	/// `let error = ChunkError::request(e);`
	pub(crate) fn request(error: reqwest::Error) -> Self {
		Self::Request(crate::net::error_text::error_text(error))
	}

	/// 待てば直りうる一時的な失敗か。再試行するかの判定に使う。
	///
	/// - true: 送信・受信の失敗 (`Request`)、時間切れ (`Timeout`)、5xx と 429 の状態コード
	/// - false: 恒久的な 4xx (404、410、416 など)、長さや範囲の不一致、取り直しの失敗、全長の変化、取り消しなど
	/// - 403 (`Forbidden`) は false。URL の取り直しで直すため、再試行とは別に扱う
	///
	/// # 戻り値
	/// 一時的なら true
	///
	/// # 例
	/// `if !error.is_transient() { return Err(error); }`
	pub fn is_transient(&self) -> bool {
		match self {
			Self::Request(_) | Self::Timeout => true,
			Self::Status(code) => StatusCode::from_u16(*code)
				.is_ok_and(|s| s.is_server_error() || s == StatusCode::TOO_MANY_REQUESTS),
			_ => false,
		}
	}

	/// 取得をやり直せば直りうるか。失敗した先読みを読み手が取り直すかの判定に使う。
	///
	/// - 一時的な失敗 (`is_transient`) と、URL の取り直しで直る 403
	///
	/// # 戻り値
	/// やり直す価値があれば true
	///
	/// # 例
	/// `Err(error) if prefetch && error.is_recoverable() => { /* 取り直す */ }`
	pub fn is_recoverable(&self) -> bool {
		self.is_transient() || matches!(self, Self::Forbidden)
	}
}

/// ストリームが取得中のチャンクの範囲。試験と診断で、読み取りが始めた取得を見るためのもの。
///
/// - `end` は範囲の終わり (含まない)
/// - `prefetch` は先読みで始めた取得か
///
/// 呼び出し方:
/// ```ignore
/// assert_eq!(stream.in_flight(), Some(InFlight { start: 1000, end: 2000, prefetch: true }));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlight {
	pub start: u64,
	pub end: u64,
	pub prefetch: bool,
}

/// 入力の取得の取り消し。入力とそのストリームの取得タスクで共有する。
///
/// - `cancel` の後、進行中の取得・`available_at` の待ち・URL の取り直しは `ChunkError::Cancelled` で終わり、
///   以後の読み取りも同じエラーを返す。取り消しは戻せない
/// - 曲を止める・捨てるときにバックエンドが立てる
///
/// 呼び出し方:
/// ```ignore
/// let cancel = request.cancel_handle();
/// // 曲を止めるとき
/// cancel.cancel();
/// ```
#[derive(Clone)]
pub struct ChunkCancel(Arc<watch::Sender<bool>>);

impl ChunkCancel {
	/// 取り消していない状態で作る。
	///
	/// # 例
	/// `let cancel = ChunkCancel::new();`
	pub(crate) fn new() -> Self {
		let (tx, _rx) = watch::channel(false);
		Self(Arc::new(tx))
	}

	/// 取り消す。何度呼んでもよい。
	///
	/// # 例
	/// `cancel.cancel();`
	pub fn cancel(&self) {
		self.0.send_replace(true);
	}

	/// 取り消したか。
	///
	/// # 例
	/// `if cancel.is_cancelled() { return; }`
	pub fn is_cancelled(&self) -> bool {
		*self.0.borrow()
	}

	/// 取り消されるまで待つ。取り消し済みならすぐに返る。
	///
	/// # 例
	/// `tokio::select! { _ = cancel.cancelled() => {}, _ = work => {} }`
	pub(crate) async fn cancelled(&self) {
		let mut rx = self.0.subscribe();
		// 送り手は self が持つため閉じない。閉じたときも待ち続けずに返る
		let _ = rx.wait_for(|cancelled| *cancelled).await;
	}
}

/// `ChunkFailure` の中身。
#[derive(Default)]
struct FailureState {
	/// 最後に記録した失敗
	error: ArcSwapOption<ChunkError>,
	/// 記録がまだ確定していない (確かめている途中) か
	settling: AtomicBool,
}

/// 入力の失敗の記録。入力とそこから作ったストリームで共有する。
///
/// - `AsyncAdapterStream` 経由では読み取りのエラーがトラックの終端に見えるため、
///   トラックが終わったときにこれを見て、自然な終端か失敗かを判別する
/// - 最後に起きた失敗だけを持つ
/// - 記録が後から決まる入力 (PipeInput の子の終了コード) は `settling` で確定を約束する。
///   曲の終わりを読む側 (Songbird のイベントのハンドラ) が `wait_settled` で非同期に待ってから `get` で読む。
///   ミキサーのスレッドでも Tokio のスレッドでも同期では待たない
///
/// 呼び出し方:
/// ```ignore
/// let failure = request.failure();
/// // トラックの終了時
/// if let Some(error) = failure.get() { /* 現在位置から再開 */ }
/// ```
#[derive(Clone, Default)]
pub struct ChunkFailure(Arc<FailureState>);

impl ChunkFailure {
	/// 記録された失敗を返す。待たない (確定の途中でも、その時点の記録を返す)。
	///
	/// # 戻り値
	/// 失敗していなければ None
	///
	/// # 例
	/// `let failed = failure.get().is_some();`
	pub fn get(&self) -> Option<Arc<ChunkError>> {
		self.0.error.load_full()
	}

	/// 記録がまだ確定していない (確かめている途中) か。
	///
	/// # 例
	/// `if failure.is_settling() { /* 終わりの判定を次へ回す */ }`
	pub fn is_settling(&self) -> bool {
		self.0.settling.load(Ordering::Acquire)
	}

	/// 記録が確定するまで非同期に待つ。上限は `SETTLE_WAIT_MAX`。確定の途中でなければすぐ返る。
	///
	/// - `SETTLE_POLL` ごとに確かめる (Tokio のスレッドを止めない)
	/// - 上限を過ぎたら WARN を残して返る (呼び出し側はその時点の記録で判定する)
	///
	/// # 例
	/// `failure.wait_settled().await; let failed = failure.get();`
	pub async fn wait_settled(&self) {
		let started = std::time::Instant::now();
		while self.is_settling() {
			if started.elapsed() >= SETTLE_WAIT_MAX {
				tracing::warn!("入力の失敗の記録が確定しないまま読みます");
				return;
			}
			tokio::time::sleep(SETTLE_POLL).await;
		}
	}

	/// 失敗を記録する。読み取りがエラーで終わるときに呼ぶ。
	///
	/// # 例
	/// `failure.record(error.clone());`
	pub(crate) fn record(&self, error: ChunkError) {
		self.0.error.store(Some(Arc::new(error)));
	}

	/// 記録がまだ確定していないことを示す印を返す。印を捨てると確定し、`get` の待ちが解ける。
	///
	/// - 印を持つ側は、捨てる前に要る記録 (`record`) を済ませる
	/// - 印は別のスレッドへ渡してよい。panic で捨てられても確定する
	///
	/// # 例
	/// ```ignore
	/// let settling = failure.settling();
	/// std::thread::spawn(move || { /* 確かめて record */ drop(settling); });
	/// ```
	pub(crate) fn settling(&self) -> Settling {
		self.0.settling.store(true, Ordering::Release);
		Settling(Arc::clone(&self.0))
	}

	/// 試験から失敗を記録する。本番のコードからは呼ばない。
	///
	/// # 例
	/// `failure.record_for_test(ChunkError::Forbidden);`
	#[doc(hidden)]
	pub fn record_for_test(&self, error: ChunkError) {
		self.record(error);
	}
}

/// `ChunkFailure::settling` の印。捨てると記録が確定する。
pub(crate) struct Settling(Arc<FailureState>);

impl Drop for Settling {
	/// 確定の印を下ろす。`wait_settled` で待っている側は次の確かめで返る。
	///
	/// - 記録 (`record`) は印を捨てる前に済ませるため、印が下りた後の `get` は確定した記録を読む
	fn drop(&mut self) {
		self.0.settling.store(false, Ordering::Release);
	}
}

/// 期限の前の URL の取り直しを、間隔を空けて 1 回ずつ許す門。取得先 (`chunked`・`hls`) が 1 つずつ持つ。
///
/// - 期限までの残りが余裕以下で、前回の許可から間隔が過ぎていれば、1 回だけ許す
/// - 先読みと読み手が並んで呼んでも、許すのは 1 回だけ (比較と交換で決める)
///
/// 呼び出し方:
/// ```ignore
/// let gate = ExpiryGate::new();
/// if let Some(expires_at) = gate.due(source.expires_at, margin, interval) { /* 取り直す */ }
/// ```
pub(crate) struct ExpiryGate {
	/// 次に許してよい時刻 (UNIX 秒)
	next_check: AtomicI64,
}

impl ExpiryGate {
	/// すぐに許せる状態で作る。
	///
	/// # 例
	/// `let gate = ExpiryGate::new();`
	pub(crate) fn new() -> Self {
		Self {
			next_check: AtomicI64::new(i64::MIN),
		}
	}

	/// 取り直しが要るかを判定する。要るときは次の許可を `interval` 後に延ばす。
	///
	/// # 引数
	/// - `expires_at`: 今の URL の期限 (UNIX 秒)。None は期限が分からない
	/// - `margin`: 期限までの残りがこれ以下なら取り直す。ZERO は期限を過ぎたときだけ
	/// - `interval`: 許した後、次に許すまでの間隔
	///
	/// # 戻り値
	/// 取り直すべきなら今の URL の期限。期限が不明、余裕がある、前回の許可から間が無いときは None
	///
	/// # 例
	/// `if let Some(expires_at) = gate.due(Some(expires), margin, EXPIRY_RECHECK_INTERVAL) { ... }`
	pub(crate) fn due(
		&self,
		expires_at: Option<i64>,
		margin: Duration,
		interval: Duration,
	) -> Option<i64> {
		let expires_at = expires_at?;
		let margin = i64::try_from(margin.as_secs()).unwrap_or(i64::MAX);
		let now = now_secs();
		if now.saturating_add(margin) < expires_at {
			return None;
		}
		let next = self.next_check.load(Ordering::Relaxed);
		if now < next {
			return None;
		}
		let interval = i64::try_from(interval.as_secs()).unwrap_or(i64::MAX);
		// 並んで呼ばれても 1 回だけ許す
		self.next_check
			.compare_exchange(
				next,
				now.saturating_add(interval),
				Ordering::Relaxed,
				Ordering::Relaxed,
			)
			.ok()?;
		Some(expires_at)
	}
}

/// 応答の本文を、ちょうど `expected` バイト読む。
///
/// - 本文を読む前に `Content-Length` を確かめ、読む量も `expected` までに抑える
///   (大きな本文を読み切らず、本文の途中で止まる応答もすぐに断るため)
/// - 上限時間は呼び出し側が外から包む
///
/// # 引数
/// - `response`: 状態コードと範囲を確かめ終えた応答
/// - `expected`: 要求の範囲の大きさ (1 回の取得の大きさ以下であること。その大きさで確保する)
///
/// # 戻り値
/// 本文 (長さは `expected`)
///
/// # エラー
/// - `Length`: `Content-Length` か本文の長さが `expected` と違う
/// - `Request`: 本文の受信の失敗
///
/// # 例
/// `let data = read_exact_body(response, end - start).await?;`
pub(crate) async fn read_exact_body(
	mut response: reqwest::Response,
	expected: u64,
) -> Result<Bytes, ChunkError> {
	if let Some(length) = response.content_length() {
		if length != expected {
			return Err(ChunkError::Length {
				got: length,
				expected,
			});
		}
	}
	let mut data = BytesMut::with_capacity(usize::try_from(expected).unwrap_or(0));
	while let Some(part) = response.chunk().await.map_err(ChunkError::request)? {
		let got = (data.len() + part.len()) as u64;
		if got > expected {
			return Err(ChunkError::Length { got, expected });
		}
		data.extend_from_slice(&part);
	}
	if data.len() as u64 != expected {
		return Err(ChunkError::Length {
			got: data.len() as u64,
			expected,
		});
	}
	Ok(data.freeze())
}

/// `Content-Range: bytes a-b/total` を読む。全長が `*` (不明) の形も受ける。
///
/// # 引数
/// - `value`: ヘッダーの値
///
/// # 戻り値
/// (開始, 終了 (含む), 全長)。全長は `*` なら None。読めない形、開始が終了より後なら None
///
/// # 例
/// `assert_eq!(parse_content_range("bytes 0-9/*"), Some((0, 9, None)));`
pub(crate) fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
	let spec = value.trim().strip_prefix("bytes ")?;
	let (range, total) = spec.split_once('/')?;
	let (start, end) = range.split_once('-')?;
	let start: u64 = start.trim().parse().ok()?;
	let end: u64 = end.trim().parse().ok()?;
	let total = match total.trim() {
		"*" => None,
		total => Some(total.parse().ok()?),
	};
	(start <= end).then_some((start, end, total))
}

/// 解決結果のヘッダー (`ResolvedStream::http_headers`) を reqwest のヘッダーにする。
///
/// - 不正なヘッダー名・値は警告して捨てる (要求全体を失敗させないため)
///
/// # 引数
/// - `headers`: 解決結果のヘッダー
///
/// # 戻り値
/// 要求に付けるヘッダー
///
/// # 例
/// `let headers = header_map(&stream.http_headers);`
pub(crate) fn header_map(
	headers: &std::collections::BTreeMap<String, String>,
) -> reqwest::header::HeaderMap {
	let mut map = reqwest::header::HeaderMap::new();
	for (name, value) in headers {
		match (
			reqwest::header::HeaderName::from_bytes(name.as_bytes()),
			reqwest::header::HeaderValue::from_str(value),
		) {
			(Ok(name), Ok(value)) => {
				map.insert(name, value);
			}
			_ => tracing::warn!(header = %name, "不正なヘッダーを捨てました"),
		}
	}
	map
}

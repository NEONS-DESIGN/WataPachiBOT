//! Range 要求で読む入力 (`chunked`・`hls`) と予備の入力 (`pipe`) が共有する型と部品。
//!
//! - 取得の設定 (`ChunkConfig`)、エラー (`ChunkError`)、取り消し (`ChunkCancel`)、失敗の記録 (`ChunkFailure`)、
//!   URL の取り直しの口 (`UrlRefresher`) を持つ
//! - 期限の前の取り直しの判定 (`ExpiryGate`)、本文の読み取り (`read_exact_body`)、
//!   `Content-Range` の読み取り (`parse_content_range`)、Range 要求の 1 回の取得 (`fetch_range_once`。
//!   取得先ごとの確かめは `RangeCheck`)、再試行の待ち (`retry_delay`) を持つ
//! - Range 要求で読む入力の本体 (`RangeStream`・`RangeRequest`) を持つ。読み取り位置とバッファ、先読み、
//!   取得中のタスクの入れ替え、再試行、403 での取り直し、取り消し、失敗の記録はここで 1 か所にまとめる。
//!   取得先に固有の部分 (仮想のファイルの形、1 回の要求、URL の取り直し) は `RangeBackend` の実装に置く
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
use std::future::Future;
use std::io::{Error as IoError, ErrorKind, Result as IoResult, SeekFrom};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use reqwest::StatusCode;
use songbird::input::{
	AsyncAdapterStream, AsyncMediaSource, AudioStream, AudioStreamError, Compose, Input,
};
use symphonia::core::io::MediaSource;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use crate::audio::watch::{ReadActivity, WatchedSource};
use crate::config::Config;
use crate::db::now_secs;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};
use crate::resolver::cached::CachedResolver;
use crate::resolver::Resolver;

/// 1 回目の再試行の前に待つ時間。2 回目からは倍ずつ延ばす (`retry_delay`)。設定項目に無いため固定値にする。
pub(crate) const RETRY_DELAY: Duration = Duration::from_millis(500);
/// 再試行の前に待つ時間の上限。延ばした待ちをこれで抑える。設定項目に無いため固定値にする。
pub(crate) const RETRY_DELAY_MAX: Duration = Duration::from_secs(4);
/// 失敗した先読みを、読み手が達する前に取り直す回数の上限 (取得ごと)。
/// 使い切った後の失敗は、読み手が達したときの取り直し (1 回) に任せる。設定項目に無いため固定値にする。
pub const PREFETCH_RESTART_MAX: u32 = 2;
/// 読み手が待つ取得の終わりを、読み取り位置からこの割合 (分子 / 分母) の取得量の分だけ先まで取る。
/// シークの先が境界の後半のとき、すぐに先読みの完了を待たないため。設定項目に無いため固定値にする。
pub(crate) const BLOCKING_TAIL_NUMERATOR: u64 = 1;
pub(crate) const BLOCKING_TAIL_DENOMINATOR: u64 = 2;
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

	/// 先読みの 1 回の取得量を返す。
	///
	/// # 戻り値
	/// `chunk_size`。0 の設定でも止まらないよう 1 以上にする
	///
	/// # 例
	/// `let size = config.prefetch_size();`
	pub fn prefetch_size(&self) -> u64 {
		self.chunk_size.max(1)
	}

	/// 読み手が待つ取得の大きさ (曲の始め、シークの直後の取得量) を返す。
	///
	/// # 戻り値
	/// `initial_chunk_size`。0 または `chunk_size` 以上なら `prefetch_size`
	///
	/// # 例
	/// `let size = config.blocking_size();`
	pub fn blocking_size(&self) -> u64 {
		match self.initial_chunk_size {
			0 => self.prefetch_size(),
			size => size.min(self.prefetch_size()),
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

/// 再試行の前に待つ時間を返す。`RETRY_DELAY` から倍ずつ延ばし、`RETRY_DELAY_MAX` で抑える。
///
/// - 0.5・1・2・4・4… 秒 (既定の値のとき)
/// - 一時的な失敗が続くとき、配信元に同じ間隔で要求を重ねないため
///
/// # 引数
/// - `waits`: これまでに待った回数 (0 から数える)
///
/// # 戻り値
/// 今回待つ時間
///
/// # 例
/// `sleep(retry_delay(waits)).await;`
pub fn retry_delay(waits: u32) -> Duration {
	// 上限を超える倍数は上限で抑えるため、桁あふれしない範囲に止める
	let factor = 1u32 << waits.min(u32::BITS - 1);
	RETRY_DELAY.saturating_mul(factor).min(RETRY_DELAY_MAX)
}

/// Range 要求の応答の確かめのうち、取得先ごとに違う部分。`fetch_range_once` に渡す。
///
/// - 共通の側 (`fetch_range_once`) が行うもの: Range の付与、送信、403 の判別、206 以外の状態の判別、
///   本文の長さの確かめと読み取り、上限時間
/// - 取得先が決めるもの: 状態を見る前の確かめ (転送の検知など)、200 を受けるか、206 の `Content-Range` の確かめ
pub(crate) trait RangeCheck: Sync {
	/// 状態コードを見る前に応答を確かめる。既定は何もしない。
	///
	/// # エラー
	/// 受け付けない応答 (転送された URL など)
	///
	/// # 例
	/// `check.check_origin(&response)?;`
	fn check_origin(&self, _response: &reqwest::Response) -> Result<(), ChunkError> {
		Ok(())
	}

	/// 200 (範囲を無視した全体の応答) を受け付けるか。既定は false。
	///
	/// # 例
	/// `if check.accepts_full() { ... }`
	fn accepts_full(&self) -> bool {
		false
	}

	/// 206 の応答の `Content-Range` を確かめる。
	///
	/// # 引数
	/// - `headers`: 応答のヘッダー
	///
	/// # エラー
	/// 無い・読めない、または範囲か全長が要求と違う
	///
	/// # 例
	/// `check.check_content_range(response.headers())?;`
	fn check_content_range(&self, headers: &reqwest::header::HeaderMap) -> Result<(), ChunkError>;
}

/// 範囲を Range 要求で 1 回だけ取る。チャンクの入力と HLS の断片の取得が共有する。
///
/// - 要求に `Range: bytes=<start>-<end - 1>` を付ける
/// - 状態を見る前に `check.check_origin` を確かめる
/// - 403 は `Forbidden`。206 は `check.check_content_range` を確かめ、200 は `check.accepts_full` のときだけ受ける。
///   それ以外の状態は `Status`
/// - 本文は `read_exact_body` で読む (`Content-Length` を先に確かめ、要求の範囲までしか読まない)
/// - 送信から本文の読み終わりまでを `fetch_timeout` で打ち切る
///
/// # 引数
/// - `request`: URL とヘッダーを付けた要求 (Range は付けない)
/// - `start`: 開始バイト
/// - `end`: 終了バイト (含まない)。`start < end` であること
/// - `fetch_timeout`: 1 回の要求の上限
/// - `check`: 取得先に固有の確かめ
///
/// # 戻り値
/// 本文 (長さは `end - start`)
///
/// # エラー
/// `Forbidden`、`Status`、`Request`、`Timeout`、`Length`、`check` の返すエラー
///
/// # 例
/// `let data = fetch_range_once(client.get(url), 0, 1024, timeout, &check).await?;`
pub(crate) async fn fetch_range_once<C: RangeCheck>(
	request: reqwest::RequestBuilder,
	start: u64,
	end: u64,
	fetch_timeout: Duration,
	check: &C,
) -> Result<Bytes, ChunkError> {
	let request = request.header(
		reqwest::header::RANGE,
		format!("bytes={start}-{}", end.saturating_sub(1)),
	);
	let expected = end.saturating_sub(start);
	tokio::time::timeout(fetch_timeout, async {
		let response = request.send().await.map_err(ChunkError::request)?;
		check.check_origin(&response)?;
		let status = response.status();
		if status == StatusCode::FORBIDDEN {
			return Err(ChunkError::Forbidden);
		}
		if status == StatusCode::PARTIAL_CONTENT {
			check.check_content_range(response.headers())?;
		} else if !(status == StatusCode::OK && check.accepts_full()) {
			return Err(ChunkError::Status(status.as_u16()));
		}
		read_exact_body(response, expected).await
	})
	.await
	.map_err(|_| ChunkError::Timeout)?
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

/// 入力の種類ごとのログの文言。`RangeBackend::TEXTS` に置く。
///
/// - 文言に URL を入れないこと
///
/// 呼び出し方:
/// ```ignore
/// const TEXTS: RangeTexts = RangeTexts {
///     early_refresh_failed: "期限前の URL の取り直しに失敗しました。今の URL を使い続けます",
///     read_cancelled: "取り消したチャンク入力の読み取りを終えます",
///     read_failed: "チャンク入力の読み取りに失敗しました",
///     empty: "全長 0 のストリームは再生できません",
/// };
/// ```
#[derive(Debug, Clone, Copy)]
pub struct RangeTexts {
	/// 期限前の取り直しに失敗し、今の URL を使い続けるときの警告
	pub early_refresh_failed: &'static str,
	/// 取り消した後の読み取りを終えるときの debug ログ
	pub read_cancelled: &'static str,
	/// 読み取りが失敗で終わるときの error ログ
	pub read_failed: &'static str,
	/// 中身が無く再生できないときの error ログ
	pub empty: &'static str,
}

/// Range 要求で読む入力 (`RangeStream`) の、取得先に固有の部分。
///
/// - 共通の側 (`RangeStream`・`RangeRequest`) が持つもの: 読み取り位置とバッファ、取得中のタスク 1 つ、先読み、
///   再試行の回数と待ち、403 での取り直しの順序、期限前の取り直しの失敗の扱い、取り消し、失敗の記録
/// - 取得先が持つもの: 仮想のファイルの形 (全長・メモリから返す見出し)、1 回の取得の範囲の決め方、
///   範囲から要求の相手への直し方、1 回の要求、URL の取り直し、期限の判定、取得の前の待ち
/// - 返す future は `Send` であること (取得は `tokio::spawn` したタスクで走らせるため)
/// - `RangeRequest::from_backend` は crate の中だけで使える。外からは `ChunkedRequest::new`・`HlsRequest::new` で作る
///
/// 呼び出し方 (crate の中):
/// ```ignore
/// impl RangeBackend for MyBackend { /* ... */ }
/// let request = RangeRequest::from_backend(MyBackend::new(...));
/// let input: Input = request.into();
/// ```
pub trait RangeBackend: Send + Sync + 'static {
	/// 仮想のファイルの範囲を、要求の相手の言葉 (断片の番号とその中の位置など) に直したもの。
	type Target: Send + Sync + 'static;

	/// ログの文言。
	const TEXTS: RangeTexts;

	/// 曲の識別子。ログに出す。
	///
	/// # 例
	/// `let label = backend.key().log_label();`
	fn key(&self) -> &TrackKey;

	/// チャンク取得の設定。1 回の取得量と試行回数を共通の側が読む。
	///
	/// # 例
	/// `let attempts = backend.config().attempts.max(1);`
	fn config(&self) -> &ChunkConfig;

	/// 仮想のファイルの全長。`byte_len` と `SeekFrom::End` に使う。
	///
	/// # 例
	/// `let total = backend.total_len();`
	fn total_len(&self) -> u64;

	/// 仮想のファイルの先頭の、メモリから返す範囲 (HLS の組み直した見出しなど)。無ければ空。
	///
	/// - この範囲の読み取りは通信せず、取り消した後も読める
	/// - 全長がこの長さ以下なら中身が無いとみなし、入力を作らない (`ChunkError::Empty`)
	///
	/// # 例
	/// `let head = backend.head();`
	fn head(&self) -> &[u8] {
		&[]
	}

	/// `start` から始める 1 回の取得の終わり (含まない) を決める。
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト
	/// - `size`: 共通の側が決めた取得量 (先読みは `chunk_size`、読み手が待つ取得は `initial_chunk_size`)。1 以上
	///
	/// # 戻り値
	/// 終わりのバイト (含まない)。`start` より大きいこと
	///
	/// # エラー
	/// `start` から取得できない (HLS の断片の中身の外など)
	///
	/// # 例
	/// `let end = backend.chunk_end(start, size)?;`
	fn chunk_end(&self, start: u64, size: u64) -> Result<u64, ChunkError>;

	/// 読み手が位置 `pos` を読むために待つ取得の開始バイトを決める。取得中の範囲が位置を含むときは呼ばれない。
	///
	/// # 引数
	/// - `pos`: 仮想のファイルの読み取り位置。見出しの範囲の外で、全長より前
	/// - `size`: 読み手が待つ取得の大きさ (`initial_chunk_size`)。1 以上
	///
	/// # 戻り値
	/// 開始バイト (`pos` 以下)
	///
	/// # エラー
	/// 位置から取得できない (HLS の断片の中身の外など)
	///
	/// # 例
	/// `let start = backend.blocking_start(pos, size)?;`
	fn blocking_start(&self, pos: u64, size: u64) -> Result<u64, ChunkError>;

	/// 仮想のファイルの範囲を、要求の相手の言葉に直す。取得の初めに 1 回だけ呼ぶ。
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト
	/// - `end`: 終了バイト (含まない)。`chunk_end` で決めた値
	///
	/// # エラー
	/// 直せない範囲。再試行せずに返す
	///
	/// # 例
	/// `let target = backend.locate(start, end)?;`
	fn locate(&self, start: u64, end: u64) -> Result<Self::Target, ChunkError>;

	/// 通信せずに返せるなら返す (解いた断片の持ち分など)。取得の初めに 1 回だけ呼ぶ。
	///
	/// # 戻り値
	/// 範囲のバイト列。持っていなければ None
	///
	/// # 例
	/// `if let Some(data) = backend.cached(&target) { return Ok(data); }`
	fn cached(&self, _target: &Self::Target) -> Option<Bytes> {
		None
	}

	/// 試行の前に、期限による取り直しが要るかを判定する。試行のたびに呼ぶ。
	///
	/// - 要ると判定したら、次の判定を間隔の後に延ばす (`ExpiryGate`)
	///
	/// # 引数
	/// - `prefetch`: 先読みの取得か
	///
	/// # 戻り値
	/// 取り直すべきなら今の URL の期限 (UNIX 秒)。要らなければ None
	///
	/// # 例
	/// `if let Some(expires_at) = backend.refresh_due(prefetch) { ... }`
	fn refresh_due(&self, prefetch: bool) -> Option<i64>;

	/// URL を取り直して差し替える。
	///
	/// # 引数
	/// - `early`: 期限前の取り直しか (false は 403 を受けたとき)
	///
	/// # エラー
	/// 取り直しの失敗。403 の後の失敗は再試行せずに入力の失敗になる
	///
	/// # 例
	/// `backend.refresh(false).await?;`
	fn refresh(&self, early: bool) -> impl Future<Output = Result<(), ChunkError>> + Send;

	/// 期限の判定と取り直しの後、要求の直前に待つ。試行のたびに呼ぶ。既定は何もしない。
	///
	/// # 例
	/// `backend.before_fetch().await;`
	fn before_fetch(&self) -> impl Future<Output = ()> + Send {
		async {}
	}

	/// 範囲を 1 回だけ要求する。
	///
	/// # 引数
	/// - `target`: `locate` で直した範囲
	///
	/// # 戻り値
	/// 範囲のバイト列 (長さは仮想のファイルの範囲の大きさ)
	///
	/// # エラー
	/// 403 は `Forbidden` (取り直してから再試行する)。一時的な失敗 (`ChunkError::is_transient`) は待って再試行し、
	/// それ以外はその場で返す
	///
	/// # 例
	/// `let data = backend.fetch_once(&target).await?;`
	fn fetch_once(
		&self,
		target: &Self::Target,
	) -> impl Future<Output = Result<Bytes, ChunkError>> + Send;

	/// 403 を受けたことを警告のログに出す。
	///
	/// # 例
	/// `backend.log_forbidden(&target);`
	fn log_forbidden(&self, target: &Self::Target);

	/// 試行の失敗 (403 以外) を警告のログに出す。
	///
	/// # 引数
	/// - `target`: 試行の範囲
	/// - `attempt`: 0 から数えた試行の番号
	/// - `error`: 失敗
	///
	/// # 例
	/// `backend.log_attempt_failed(&target, attempt, &error);`
	fn log_attempt_failed(&self, target: &Self::Target, attempt: u32, error: &ChunkError);
}

/// 取得の共有部分。ストリームと取得タスクが `Arc` で共有する。
struct RangeCore<B> {
	backend: B,
	failure: ChunkFailure,
	cancel: ChunkCancel,
	/// 期限前の取り直しを別のタスクで進めている途中か。同時に 1 つだけ走らせる
	refreshing: Arc<AtomicBool>,
}

/// 期限前の取り直しのタスクが持つ印。捨てると (終わる、取り消される、中断される) 途中の印を下ろす。
struct RefreshSlot(Arc<AtomicBool>);

impl Drop for RefreshSlot {
	/// 途中の印を下ろし、次の期限前の取り直しを許す。
	fn drop(&mut self) {
		self.0.store(false, Ordering::Release);
	}
}

impl<B: RangeBackend> RangeCore<B> {
	/// 先読みの 1 回の取得量を返す (`ChunkConfig::prefetch_size`)。
	///
	/// # 例
	/// `let size = core.chunk_size();`
	fn chunk_size(&self) -> u64 {
		self.backend.config().prefetch_size()
	}

	/// 読み手が待つ取得の大きさを返す (`ChunkConfig::blocking_size`)。
	///
	/// # 例
	/// `let size = core.blocking_size();`
	fn blocking_size(&self) -> u64 {
		self.backend.config().blocking_size()
	}

	/// 期限前の取り直しを別のタスクで始める。待たずに返る。
	///
	/// - 今の URL はまだ使えるため、取得は取り直しを待たずに今の URL で進める
	/// - 取り直しが走っている間は新たに始めない
	/// - 取り消し (`ChunkCancel`) で打ち切る。失敗は警告を残すだけ (今の URL を使い続ける)
	/// - tokio のランタイムの中で呼ぶ
	///
	/// # 例
	/// `self.spawn_early_refresh();`
	fn spawn_early_refresh(self: &Arc<Self>) {
		if self.refreshing.swap(true, Ordering::AcqRel) {
			return;
		}
		let slot = RefreshSlot(Arc::clone(&self.refreshing));
		let core = Arc::clone(self);
		tokio::spawn(async move {
			let _slot = slot;
			let outcome = tokio::select! {
				biased;
				() = core.cancel.cancelled() => None,
				result = core.backend.refresh(true) => Some(result),
			};
			match outcome {
				Some(Ok(())) => {}
				Some(Err(error)) => {
					tracing::warn!(key = %core.backend.key().log_label(), %error, "{}", B::TEXTS.early_refresh_failed)
				}
				None => {
					tracing::debug!(key = %core.backend.key().log_label(), "取り消したため期限前の取り直しを打ち切ります")
				}
			}
		});
	}

	/// `delay` の分待ってから範囲を取得する。再試行と URL の取り直しを含み、取り消しと競わせる。
	///
	/// - 取り消されたら、始める前の待ち・取得・再試行の待ち・取り直しのどこにいても `Cancelled` で終わる
	/// - `delay` はふつう 0。失敗した先読みを読み手が達する前に取り直すときだけ、前の周の再試行の待ちに続けて
	///   延ばした間隔を置く (失敗が続く取得先へ間を空けずに要求を重ねないため)
	///
	/// # 引数
	/// - `delay`: 取得を始める前に待つ時間
	/// - `start`: 仮想のファイルの開始バイト
	/// - `end`: 終了バイト (含まない)。`chunk_end` で決めた値
	/// - `prefetch`: 先読みか
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `end - start`)
	///
	/// # エラー
	/// `fetch_with_retry` のエラー、取り消しは `Cancelled`
	///
	/// # 例
	/// `let data = Arc::clone(&core).fetch_after(Duration::ZERO, 0, 1024, false).await?;`
	async fn fetch_after(
		self: Arc<Self>,
		delay: Duration,
		start: u64,
		end: u64,
		prefetch: bool,
	) -> Result<Bytes, ChunkError> {
		tokio::select! {
			biased;
			() = self.cancel.cancelled() => Err(ChunkError::Cancelled),
			result = async {
				// 0 の sleep もタイマーの次の刻みまで戻らないため、待ちが無いときは呼ばない
				if !delay.is_zero() {
					sleep(delay).await;
				}
				self.fetch_with_retry(start, end, prefetch).await
			} => result,
		}
	}

	/// 範囲を取得する。再試行と URL の取り直しを含む。
	///
	/// - 初めに範囲を取得先の言葉に直し (`locate`)、通信せずに返せれば返す (`cached`)
	/// - 試行の前に期限を確認し (`refresh_due`)、要れば取り直す。期限の前 (今の URL がまだ使える) なら、
	///   取り直しは別のタスクに出して待たず、今の URL ですぐ取る (`spawn_early_refresh`)。
	///   期限を過ぎていれば先に取り直し、失敗したらその失敗を返す
	/// - 要求の直前に取得先の待ち (`before_fetch`) を行う
	/// - 403 なら取り直して同じ範囲を待たずに要求する (最後の試行では取り直さない)。
	///   一時的な失敗 (`is_transient`) は `retry_delay` の分 (0.5・1・2 秒…と延ばす) 待って再試行する
	/// - 恒久的な失敗と、403 の後の取り直しの失敗は再試行せずに返す
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト
	/// - `end`: 終了バイト (含まない)
	/// - `prefetch`: 先読みか
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `end - start`)
	///
	/// # エラー
	/// 試行回数を使い切ったときは最後の失敗。直せない範囲、恒久的な失敗、取り直しの失敗はその場で返す
	///
	/// # 例
	/// `let data = self.fetch_with_retry(0, 1024, true).await?;`
	async fn fetch_with_retry(
		self: &Arc<Self>,
		start: u64,
		end: u64,
		prefetch: bool,
	) -> Result<Bytes, ChunkError> {
		let backend = &self.backend;
		let target = backend.locate(start, end)?;
		if let Some(data) = backend.cached(&target) {
			return Ok(data);
		}
		let attempts = backend.config().attempts.max(1);
		let mut last_error = ChunkError::Timeout;
		let mut waits = 0;
		for attempt in 0..attempts {
			let is_last = attempt + 1 == attempts;
			if attempt > 0 && !matches!(last_error, ChunkError::Forbidden) {
				sleep(retry_delay(waits)).await;
				waits += 1;
			}
			if let Some(expires_at) = backend.refresh_due(prefetch) {
				if now_secs() < expires_at {
					self.spawn_early_refresh();
				} else {
					backend.refresh(true).await?;
				}
			}
			backend.before_fetch().await;
			match backend.fetch_once(&target).await {
				Ok(data) => return Ok(data),
				Err(ChunkError::Forbidden) => {
					backend.log_forbidden(&target);
					if !is_last {
						backend.refresh(false).await?;
					}
					last_error = ChunkError::Forbidden;
				}
				Err(error) => {
					backend.log_attempt_failed(&target, attempt, &error);
					if !error.is_transient() {
						return Err(error);
					}
					last_error = error;
				}
			}
		}
		Err(last_error)
	}
}

/// 取得中のチャンク。
///
/// - `prefetch` は先読みで始めた取得か。先読みの失敗は、読み手がバッファから読む間に見つけて取り直し
///   (`restarts` が `PREFETCH_RESTART_MAX` まで)、それでも失敗していれば読み手が達したときに取り直す
/// - `end` は取得する範囲の終わり (含まない)
/// - `done` は読み手が達する前に受け取った先読みの結果。`task` は終わっているため、もう待たない
///   (終わった `JoinHandle` を再び待つと panic するため、結果はここから取る)
struct Pending {
	start: u64,
	end: u64,
	prefetch: bool,
	/// 失敗した先読みを、読み手が達する前に取り直した回数
	restarts: u32,
	task: JoinHandle<Result<Bytes, ChunkError>>,
	done: Option<Result<Bytes, ChunkError>>,
}

/// Range 要求で読み進めるストリーム。`AsyncRead + AsyncSeek + AsyncMediaSource`。
///
/// - 通常は `RangeRequest` を `Input` に変換して使う。試験では `RangeRequest::into_stream` で直接得る
/// - 取得中のタスクは 1 つだけ持つ。別のチャンクを要求するときは前のタスクを中断し、その結果は読まない
///   (シーク前の取得が新しい位置のバッファを上書きしない)
/// - 破棄すると取得中のタスクを中断する
///
/// 呼び出し方:
/// ```ignore
/// let mut stream = request.into_stream();
/// stream.read_to_end(&mut out).await?;
/// ```
pub struct RangeStream<B: RangeBackend> {
	core: Arc<RangeCore<B>>,
	pos: u64,
	buffer: Bytes,
	buffer_start: u64,
	pending: Option<Pending>,
}

impl<B: RangeBackend> RangeStream<B> {
	/// 取得先を返す。取得先に固有の診断 (解いた断片の番号など) に使う。
	///
	/// # 例
	/// `let segments = stream.backend().decrypted.segments();`
	pub(crate) fn backend(&self) -> &B {
		&self.core.backend
	}

	/// 失敗の記録を返す。作った `RangeRequest::failure` と同じものを共有する。
	///
	/// # 例
	/// `let failure = stream.failure();`
	pub fn failure(&self) -> ChunkFailure {
		self.core.failure.clone()
	}

	/// 取得中のチャンクを返す。試験と診断のためのもので、再生の処理からは使わない。
	///
	/// - 取得は読み取りの中でだけ始まるため、読み取りの直後に呼べば、その読み取りが始めた取得が分かる
	/// - 読み手が結果を受け取った取得は含まない
	///
	/// # 戻り値
	/// 取得中のチャンクの範囲。無ければ `None`
	///
	/// # 例
	/// `assert_eq!(stream.in_flight(), None);`
	#[doc(hidden)]
	pub fn in_flight(&self) -> Option<InFlight> {
		self.pending.as_ref().map(|pending| InFlight {
			start: pending.start,
			end: pending.end,
			prefetch: pending.prefetch,
		})
	}

	/// `start` から始まるチャンクの取得を開始する。
	///
	/// - 同じ位置を取得中なら何もしない (先読みかどうかも始めたときのまま)
	/// - 範囲の終わりは取得先が決める (`chunk_end`)。決められなければ、取得中のタスクを残したまま失敗を返す
	/// - 別の位置を取得中なら中断する。中断した結果は読まない
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト。全長より小さいこと
	/// - `size`: 取得先に渡す取得量 (先読みは `chunk_size`、読み手が待つ取得は `blocking_size_at`)。1 以上
	/// - `prefetch`: 先読みとして始めるか
	///
	/// # エラー
	/// `chunk_end` のエラー
	///
	/// # 例
	/// `self.request_chunk(1024, size, false)?;`
	fn request_chunk(&mut self, start: u64, size: u64, prefetch: bool) -> Result<(), ChunkError> {
		if self
			.pending
			.as_ref()
			.is_some_and(|pending| pending.start == start)
		{
			return Ok(());
		}
		let end = self.core.backend.chunk_end(start, size)?;
		if let Some(previous) = self.pending.take() {
			previous.task.abort();
		}
		self.pending = Some(self.spawn_fetch(start, end, prefetch, 0));
		Ok(())
	}

	/// 範囲の取得のタスクを起動し、取得中のチャンクとして返す。
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト
	/// - `end`: 終了バイト (含まない)。`chunk_end` で決めた値
	/// - `prefetch`: 先読みか
	/// - `restarts`: 失敗した先読みを読み手が達する前に取り直した回数
	///
	/// # 例
	/// `self.pending = Some(self.spawn_fetch(start, end, true, 0));`
	fn spawn_fetch(&self, start: u64, end: u64, prefetch: bool, restarts: u32) -> Pending {
		self.spawn_fetch_after(Duration::ZERO, start, end, prefetch, restarts)
	}

	/// `delay` の分待ってから範囲の取得を別タスクで始める (`spawn_fetch` と同じ)。
	///
	/// # 引数
	/// - `delay`: 取得を始める前に待つ時間 (待ちの間も取り消しで止まる)
	/// - その他は `spawn_fetch` と同じ
	///
	/// # 戻り値
	/// 取得中の記録
	///
	/// # 例
	/// `self.pending = Some(self.spawn_fetch_after(delay, start, end, true, restarts));`
	fn spawn_fetch_after(
		&self,
		delay: Duration,
		start: u64,
		end: u64,
		prefetch: bool,
		restarts: u32,
	) -> Pending {
		Pending {
			start,
			end,
			prefetch,
			restarts,
			task: tokio::spawn(Arc::clone(&self.core).fetch_after(delay, start, end, prefetch)),
			done: None,
		}
	}

	/// 読み手が待つ取得の取得量を返す。
	///
	/// - `blocking_size` を基本にし、終わりが読み取り位置から `blocking_size` の
	///   `BLOCKING_TAIL_NUMERATOR / BLOCKING_TAIL_DENOMINATOR` より手前になるなら、そこまで延ばす。
	///   開始は境界にそろえたまま (シークの先が境界の後半でも、すぐに先読みの完了を待たないため)
	///
	/// # 引数
	/// - `start`: 取得の開始バイト (`chunk_start` の値。`pos` 以下)
	/// - `pos`: 読み取り位置
	///
	/// # 戻り値
	/// `max(blocking_size, pos - start + blocking_size * 分子 / 分母)`
	///
	/// # 例
	/// `let size = self.blocking_size_at(start, self.pos);`
	fn blocking_size_at(&self, start: u64, pos: u64) -> u64 {
		let size = self.core.blocking_size();
		let tail = size * BLOCKING_TAIL_NUMERATOR / BLOCKING_TAIL_DENOMINATOR;
		size.max(pos.saturating_sub(start).saturating_add(tail))
	}

	/// 先読みのタスクが終わっていれば結果を受け取り、取り直せる失敗なら読み手が達する前に取り直す。
	///
	/// - バッファから返す読み取りのたびに呼ぶ。終わっていなければ何もしない (待たない)
	/// - 成功、取り直せない失敗、取り直しの回数 (`PREFETCH_RESTART_MAX`) を使い切った失敗は `done` に置き、
	///   読み手が達したときに使う (失敗なら今までどおり、取り直せるものを 1 回だけ取り直す)
	/// - 早く取り直すのは一時的な失敗 (`is_transient`) だけにする。403 は前の周の中で URL を取り直し済みのため、
	///   ワーカーの解決を重ねないよう、読み手が達したときの取り直しに任せる
	/// - 取り直しの前に、前の周の再試行の待ちに続けて延ばした間隔 (`retry_delay`) を置く
	///   (周をまたいでも間隔を延ばし、失敗が続く取得先へ要求を詰めて送らない)
	/// - 取り消した後は取り直さない
	///
	/// # 引数
	/// - `cx`: 読み取りの文脈。終わったタスクの結果の受け取りに使う
	///
	/// # 例
	/// `this.check_prefetch(cx);`
	fn check_prefetch(&mut self, cx: &mut Context<'_>) {
		let Some(pending) = self.pending.as_mut() else {
			return;
		};
		if !pending.prefetch || pending.done.is_some() || !pending.task.is_finished() {
			return;
		}
		let Poll::Ready(joined) = Pin::new(&mut pending.task).poll(cx) else {
			return;
		};
		let result = joined.unwrap_or_else(|error| Err(ChunkError::Task(error.to_string())));
		match result {
			Err(error)
				if error.is_transient()
					&& pending.restarts < PREFETCH_RESTART_MAX
					&& !self.core.cancel.is_cancelled() =>
			{
				let (start, end, restarts) = (pending.start, pending.end, pending.restarts + 1);
				// 1 周の中の待ちは (試行の回数 - 1) 回。その続きから延ばす
				let waits = self
					.core
					.backend
					.config()
					.attempts
					.max(1)
					.saturating_sub(1)
					.saturating_add(pending.restarts);
				let delay = retry_delay(waits);
				tracing::warn!(key = %self.core.backend.key().log_label(), start, restarts, delay_ms = delay.as_millis() as u64, %error, "先読みが失敗したため、読み手が達する前に取り直します");
				self.pending = Some(self.spawn_fetch_after(delay, start, end, true, restarts));
			}
			other => pending.done = Some(other),
		}
	}

	/// 位置を読むために待つ取得の開始バイトを返す。
	///
	/// - 取得中の範囲 (先読みを含む) が位置を含むなら、その開始バイト (取得をやり直さない)
	/// - それ以外は取得先が決める (`blocking_start`)
	///
	/// # エラー
	/// `blocking_start` のエラー
	///
	/// # 例
	/// `let start = self.chunk_start(self.pos)?;`
	fn chunk_start(&self, pos: u64) -> Result<u64, ChunkError> {
		if let Some(pending) = &self.pending {
			if pending.start <= pos && pos < pending.end {
				return Ok(pending.start);
			}
		}
		self.core
			.backend
			.blocking_start(pos, self.core.blocking_size())
	}

	/// 読み取りの失敗を error ログに出し、記録して `io::Error` に包む。
	///
	/// - 取り消し (`Cancelled`) は失敗ではないため記録せず、debug ログだけにする
	///   (止めた曲を `TrackFailed` にしないため)
	///
	/// # 例
	/// `return Poll::Ready(Err(this.fail(error)));`
	fn fail(&self, error: ChunkError) -> IoError {
		let key = self.core.backend.key().log_label();
		if matches!(error, ChunkError::Cancelled) {
			tracing::debug!(key = %key, pos = self.pos, "{}", B::TEXTS.read_cancelled);
		} else {
			tracing::error!(key = %key, pos = self.pos, %error, "{}", B::TEXTS.read_failed);
			self.core.failure.record(error.clone());
		}
		IoError::other(error)
	}
}

impl<B: RangeBackend> Drop for RangeStream<B> {
	/// 入力を捨てるときに、取得中のチャンクのタスクを止める。
	///
	/// - 止めないと、捨てた入力のための取得が終わるまで通信が続く
	///
	/// # 例
	/// `drop(stream);`
	fn drop(&mut self) {
		if let Some(pending) = self.pending.take() {
			pending.task.abort();
		}
	}
}

impl<B: RangeBackend> AsyncRead for RangeStream<B> {
	/// 見出しの範囲はメモリから返す。それ以外はバッファから返し、無ければ現在位置のチャンクを取得して待つ。
	///
	/// - 終端以降は 0 バイト (EOF)
	/// - 1 回の読み取りで見出しとその後をまたがない (見出しの終わりで短く返す)
	/// - 取得の失敗は `ChunkError` を包んだ `io::Error`。同時に error ログを出し、`ChunkFailure` に記録する
	/// - `AsyncAdapterStream` 経由では、このエラーで非同期側が止まり、トラックは終端として終わる。
	///   失敗か終端かは `ChunkFailure` で判別する
	/// - 直接使う場合は、エラーの後の読み取りで同じチャンクの取得をやり直す
	/// - 先読みの失敗は、バッファから返す間に見つけてすぐ取り直す (`check_prefetch`。回数の上限つき)。
	///   それでも失敗していたチャンクは、読み手が達したときに 1 回だけ取り直す。
	///   先読みは読み手より数十秒早く走るため、その間の一時的な回線断で入力を失敗させない。
	///   取り直すのは、やり直せば直りうる失敗 (`ChunkError::is_recoverable`) だけ
	/// - 読み手が待つ取得は境界から始め、終わりは読み取り位置の先まで延ばす (`blocking_size_at`)
	/// - 取り消した後は新しい取得を始めず `Cancelled` を返す (記録しない)。見出しの範囲は取り消した後も読める
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<IoResult<()>> {
		let this = self.get_mut();
		let total = this.core.backend.total_len();
		let head_len = this.core.backend.head().len() as u64;
		loop {
			if this.pos >= total || buf.remaining() == 0 {
				return Poll::Ready(Ok(()));
			}
			if this.pos < head_len {
				let head = this.core.backend.head();
				// 位置は見出しの中にあるため usize に収まる
				let offset = this.pos as usize;
				let count = buf.remaining().min(head.len() - offset);
				buf.put_slice(&head[offset..offset + count]);
				this.pos += count as u64;
				return Poll::Ready(Ok(()));
			}
			let buffer_end = this.buffer_start + this.buffer.len() as u64;
			if this.pos >= this.buffer_start && this.pos < buffer_end {
				// 位置は buffer 内にあるため usize に収まる
				let offset = (this.pos - this.buffer_start) as usize;
				let count = buf.remaining().min(this.buffer.len() - offset);
				buf.put_slice(&this.buffer[offset..offset + count]);
				this.pos += count as u64;
				let threshold =
					this.buffer.len() as u64 * PREFETCH_NUMERATOR / PREFETCH_DENOMINATOR;
				if this.pos - this.buffer_start >= threshold
					&& buffer_end < total
					&& !this.core.cancel.is_cancelled()
				{
					// 先読みを始められない位置なら何もしない (読み手が達したときに待つ取得で失敗を返す)
					let size = this.core.chunk_size();
					let _ = this.request_chunk(buffer_end, size, true);
				}
				this.check_prefetch(cx);
				return Poll::Ready(Ok(()));
			}
			if this.core.cancel.is_cancelled() {
				return Poll::Ready(Err(this.fail(ChunkError::Cancelled)));
			}
			let pos = this.pos;
			let start = match this.chunk_start(pos).and_then(|start| {
				let size = this.blocking_size_at(start, pos);
				this.request_chunk(start, size, false).map(|()| start)
			}) {
				Ok(start) => start,
				Err(error) => return Poll::Ready(Err(this.fail(error))),
			};
			let Some(pending) = this.pending.as_mut() else {
				return Poll::Ready(Err(
					this.fail(ChunkError::Task("取得タスクがありません".to_owned()))
				));
			};
			let result = match pending.done.take() {
				Some(result) => result,
				None => match Pin::new(&mut pending.task).poll(cx) {
					Poll::Pending => return Poll::Pending,
					Poll::Ready(joined) => {
						joined.unwrap_or_else(|error| Err(ChunkError::Task(error.to_string())))
					}
				},
			};
			let prefetch = pending.prefetch;
			this.pending = None;
			match result {
				Ok(data) => {
					this.buffer = data;
					this.buffer_start = start;
				}
				Err(error) if prefetch && error.is_recoverable() => {
					// pending を空にしたため、次の周回で先読みでない取得を始める
					tracing::warn!(key = %this.core.backend.key().log_label(), start, %error, "先読みが失敗していたため取り直します");
				}
				Err(error) => return Poll::Ready(Err(this.fail(error))),
			}
		}
	}
}

impl<B: RangeBackend> AsyncSeek for RangeStream<B> {
	/// 読み取り位置を変える。取得は次の読み取りで行う。
	///
	/// # エラー
	/// 先頭より前への移動は `InvalidInput`
	fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> IoResult<()> {
		let this = self.get_mut();
		let target = match position {
			SeekFrom::Start(offset) => i128::from(offset),
			SeekFrom::Current(offset) => i128::from(this.pos) + i128::from(offset),
			SeekFrom::End(offset) => i128::from(this.core.backend.total_len()) + i128::from(offset),
		};
		this.pos = u64::try_from(target)
			.map_err(|_| IoError::new(ErrorKind::InvalidInput, "先頭より前へのシーク"))?;
		Ok(())
	}

	/// シークを完了する。`start_seek` で位置が決まっているため常にすぐ終わる。
	///
	/// # 戻り値
	/// 新しい位置
	fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<IoResult<u64>> {
		Poll::Ready(Ok(self.pos))
	}
}

#[async_trait]
impl<B: RangeBackend> AsyncMediaSource for RangeStream<B> {
	/// 任意の位置へシークできる。常に true。
	fn is_seekable(&self) -> bool {
		true
	}

	/// 全長 (`RangeBackend::total_len`) を返す。通信はしない。
	async fn byte_len(&self) -> Option<u64> {
		Some(self.core.backend.total_len())
	}
}

/// `Input` へ変換できる遅延入力。`create_async` のたびに同じ取得先を共有するストリームを作る。
///
/// 呼び出し方:
/// ```ignore
/// let request = RangeRequest::from_backend(backend);
/// let failure = request.failure(); // バックエンドがトラックの終了時に failure.get() を見る
/// let cancel = request.cancel_handle(); // 曲を止めるときに cancel.cancel()
/// let input: Input = request.into();
/// ```
pub struct RangeRequest<B: RangeBackend> {
	core: Arc<RangeCore<B>>,
	/// ミキサーの読み取りの見張り。`create_async` が作るストリームを包む
	activity: ReadActivity,
}

impl<B: RangeBackend> RangeRequest<B> {
	/// 取得先から入力を作る。通信はしない。
	///
	/// - 読み取りの見張りには曲の識別子のラベルを付ける
	///
	/// # 引数
	/// - `backend`: 取得先
	///
	/// # 例
	/// `let request = RangeRequest::from_backend(backend);`
	pub(crate) fn from_backend(backend: B) -> Self {
		let activity = ReadActivity::labeled(backend.key().log_label());
		Self {
			core: Arc::new(RangeCore {
				backend,
				failure: ChunkFailure::default(),
				cancel: ChunkCancel::new(),
				refreshing: Arc::new(AtomicBool::new(false)),
			}),
			activity,
		}
	}

	/// 取得先を返す。作った後に取得先へ付属物 (預けた最初のチャンクなど) を渡すときに使う。
	///
	/// # 例
	/// `*request.backend().first_chunk.lock().unwrap_or_else(PoisonError::into_inner) = first;`
	pub(crate) fn backend(&self) -> &B {
		&self.core.backend
	}

	/// 読み取りの見張りを返す。`Input` に変換する前に取っておき、位置の問い合わせで
	/// ミキサーが取得の待ちで止まっているかを見る。
	///
	/// # 例
	/// `let activity = request.read_activity(); let input: Input = request.into();`
	pub fn read_activity(&self) -> ReadActivity {
		self.activity.clone()
	}

	/// 失敗の記録を返す。`Input` に変換する前に取っておき、トラックの終了時に見る。
	///
	/// # 例
	/// `let failure = request.failure(); let input: Input = request.into();`
	pub fn failure(&self) -> ChunkFailure {
		self.core.failure.clone()
	}

	/// 取り消しの口を返す。`Input` に変換する前に取っておき、曲を止めるときに `cancel` を呼ぶ。
	///
	/// - この入力から作ったすべてのストリームの取得を取り消す
	///
	/// # 例
	/// `let cancel = request.cancel_handle(); let input: Input = request.into();`
	pub fn cancel_handle(&self) -> ChunkCancel {
		self.core.cancel.clone()
	}

	/// 先頭位置のストリームを作る。通信はしない。
	///
	/// # 例
	/// `let stream = self.make_stream();`
	fn make_stream(&self) -> RangeStream<B> {
		RangeStream {
			core: Arc::clone(&self.core),
			pos: 0,
			buffer: Bytes::new(),
			buffer_start: 0,
			pending: None,
		}
	}

	/// アダプターを通さずにストリームを得る。試験用。
	///
	/// # 例
	/// `let mut stream = request.into_stream(); stream.read_to_end(&mut out).await?;`
	pub fn into_stream(self) -> RangeStream<B> {
		self.make_stream()
	}
}

#[async_trait]
impl<B: RangeBackend> Compose for RangeRequest<B> {
	/// 同期での作成は扱わない。`should_create_async` が true のため呼ばれない。
	///
	/// # エラー
	/// 常に `AudioStreamError::Unsupported`
	fn create(&mut self) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		Err(AudioStreamError::Unsupported)
	}

	/// ストリームを `AsyncAdapterStream` で包んで返す。通信は最初の読み取り (見出しの後) で行う。
	///
	/// - ミキサーが読むのはアダプターのため、その外側を読み取りの見張り (`WatchedSource`) で包む
	///
	/// # エラー
	/// 中身が無い (全長が見出しの大きさ以下) なら `AudioStreamError::Fail(ChunkError::Empty)`。`ChunkFailure` にも記録する
	async fn create_async(
		&mut self,
	) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		let backend = &self.core.backend;
		if backend.total_len() <= backend.head().len() as u64 {
			tracing::error!(key = %backend.key().log_label(), "{}", B::TEXTS.empty);
			self.core.failure.record(ChunkError::Empty);
			return Err(AudioStreamError::Fail(Box::new(ChunkError::Empty)));
		}
		let adapter = AsyncAdapterStream::new(Box::new(self.make_stream()), ADAPTER_BUFFER);
		Ok(AudioStream {
			input: Box::new(WatchedSource::new(adapter, self.activity.clone()))
				as Box<dyn MediaSource>,
		})
	}

	/// 作成は非同期で行う。常に true。
	fn should_create_async(&self) -> bool {
		true
	}
}

impl<B: RangeBackend> From<RangeRequest<B>> for Input {
	/// 遅延入力 (`Input::Lazy`) に変換する。
	///
	/// # 例
	/// `let input: Input = request.into();`
	fn from(request: RangeRequest<B>) -> Self {
		Input::Lazy(Box::new(request))
	}
}

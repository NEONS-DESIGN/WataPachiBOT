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
//!   取り直しの上限は `refresh_timeout` (ワーカーの応答の上限に、全長を取る前の `available_at` の待ちの上限を足す)
//! - 解決結果の `available_at` (YouTube が URL を 403 で拒む期間の終わり) までは取得を始めない。
//!   待つのは取得の前で、読み手と先読みのどちらが先でも同じ時刻まで待つ。上限は `available_wait_max`。
//!   403 での取り直しで `available_at` が得られたら、次の取得の前に同じく待つ
//! - 期限前の取り直しで得た URL の `available_at` が先なら、その時刻まで今の URL を使い続け、
//!   時刻が来てから差し替える (まだ使える URL を捨てて取得を止めないため)
//! - 取り直しで全長が変わったらバイト位置が使えないため、入力を失敗させる。
//!   206 の応答の `Content-Range` の開始・終了、分かれば全長が要求と違うときも同じく失敗させる
//! - 再試行するのは一時的な失敗 (送信・受信の失敗、時間切れ、5xx、429) だけ。恒久的な 4xx、
//!   全長の変化、取り直しの失敗はその場で入力を失敗させる (`ChunkError::is_transient`)
//! - 曲を止めたら `ChunkCancel` で取り消す。進行中の取得・`available_at` の待ち・取り直しを打ち切り、
//!   同期で読んでいるミキサーをすぐに解放する。取り消しは失敗として記録しない
//! - 読み取りの失敗は `ChunkFailure` に記録する。`AsyncAdapterStream` は読み取りのエラーを
//!   トラックの終端と区別しないため、音声バックエンドがトラックの終了時にこれを見て失敗か終端かを判別し、
//!   失敗ならアクターへ `AudioEvent::TrackFailed` を送る (アクターは `ChunkFailure` を見ない)
//! - URL には署名とクライアントの IP が入るため、ログにもエラーにも URL を出さない
//! - 設定・エラー・取り消し・失敗の記録の型は `ranged` に置き、HLS の入力と共有する。外からはここから使う
//!
//! 注意:
//! - 取得中のタスクは 1 つだけ持つ。別のチャンクを要求するときは前のタスクを中断する。
//!   中断されたタスクの結果は読まないため、シーク前の取得が新しい位置のバッファを上書きしない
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

use std::future::Future;
use std::io::{Error as IoError, ErrorKind, Result as IoResult, SeekFrom};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::{HeaderMap, CONTENT_RANGE, RANGE};
use reqwest::{Client, StatusCode};
use songbird::input::{
	AsyncAdapterStream, AsyncMediaSource, AudioStream, AudioStreamError, Compose, Input,
};
use symphonia::core::io::MediaSource;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::audio::ranged::{
	header_map, parse_content_range, read_exact_body, ExpiryGate, ADAPTER_BUFFER,
	PREFETCH_DENOMINATOR, PREFETCH_NUMERATOR, RETRY_DELAY,
};
use crate::audio::watch::{ReadActivity, WatchedSource};
use crate::db::now_secs;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};

pub use crate::audio::ranged::{
	ChunkCancel, ChunkConfig, ChunkError, ChunkFailure, InFlight, SourceError, UrlRefresher,
	EXPIRY_RECHECK_INTERVAL,
};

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

/// 取得の共有部分。ストリームと取得タスクが `Arc` で共有する。
struct Fetcher {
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
	failure: ChunkFailure,
	cancel: ChunkCancel,
}

impl Fetcher {
	/// 1 チャンクの大きさを返す。
	///
	/// # 戻り値
	/// `chunk_size`。0 の設定でも止まらないよう 1 以上にする
	///
	/// # 例
	/// `let end = start + fetcher.chunk_size();`
	fn chunk_size(&self) -> u64 {
		self.config.chunk_size.max(1)
	}

	/// 読み手が待つ取得の大きさを返す。
	///
	/// # 戻り値
	/// `initial_chunk_size`。0 または `chunk_size` 以上なら `chunk_size`
	///
	/// # 例
	/// `let start = pos / fetcher.blocking_size() * fetcher.blocking_size();`
	fn blocking_size(&self) -> u64 {
		match self.config.initial_chunk_size {
			0 => self.chunk_size(),
			size => size.min(self.chunk_size()),
		}
	}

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
	/// `self.refresh(false).await?;`
	async fn refresh(&self, early: bool) -> Result<(), ChunkError> {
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

	/// 範囲を 1 回だけ要求する。
	///
	/// # 引数
	/// - `start`: 開始バイト
	/// - `end`: 終了バイト (終端を含まない)。`start < end` であること
	///
	/// - 206 だけを受け付ける。200 は範囲がファイル全体のときだけ受け付ける
	/// - 206 では `Content-Range` の開始・終了が要求と同じで、全長が分かればそれが `filesize` と同じことを確かめる
	///   (位置の違う範囲を返す配信元から、壊れた音を流さないため)
	/// - 本文を読む前に `Content-Length` を確かめ、読む量も要求の範囲までに抑える
	///
	/// # エラー
	/// `Forbidden`、`Status`、`Request`、`Timeout`、`Length`、`ContentRange`
	async fn fetch_once(&self, start: u64, end: u64) -> Result<Bytes, ChunkError> {
		let source = self.source.load_full();
		let request = self
			.client
			.get(&source.url)
			.headers(source.headers.clone())
			.header(RANGE, format!("bytes={start}-{}", end - 1));
		let expected = end - start;
		let whole_file = start == 0 && end == self.filesize;
		timeout(self.config.fetch_timeout, async {
			let response = request.send().await.map_err(ChunkError::request)?;
			let status = response.status();
			if status == StatusCode::FORBIDDEN {
				return Err(ChunkError::Forbidden);
			}
			if status == StatusCode::PARTIAL_CONTENT {
				check_content_range(response.headers(), start, end, self.filesize)?;
			} else if !(status == StatusCode::OK && whole_file) {
				return Err(ChunkError::Status(status.as_u16()));
			}
			read_exact_body(response, expected).await
		})
		.await
		.map_err(|_| ChunkError::Timeout)?
	}

	/// 範囲を取得する。再試行と URL の取り直しを含み、取り消しと競わせる。
	///
	/// - 取り消されたら、取得・待ち・取り直しのどこにいても `Cancelled` で終わる
	///
	/// # 引数
	/// - `start`: 開始バイト
	/// - `end`: 終了バイト (終端を含まない)。`start < end` であること
	/// - `prefetch`: 先読みか。期限前の取り直しは先読みだけが行う
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `end - start`)
	///
	/// # エラー
	/// `fetch_with_retry` のエラー、取り消しは `Cancelled`
	///
	/// # 例
	/// `let data = Arc::clone(&fetcher).fetch(0, 1024, false).await?;`
	async fn fetch(
		self: Arc<Self>,
		start: u64,
		end: u64,
		prefetch: bool,
	) -> Result<Bytes, ChunkError> {
		tokio::select! {
			biased;
			() = self.cancel.cancelled() => Err(ChunkError::Cancelled),
			result = self.fetch_with_retry(start, end, prefetch) => result,
		}
	}

	/// 範囲を取得する。再試行と URL の取り直しを含む。
	///
	/// - 先読みでは、試行の前に期限を確認し、近ければ先に取り直す。期限前に取り直しが失敗したら警告して
	///   今の URL を使い続ける (まだ使えるため)。期限を過ぎていれば失敗を返す
	/// - 読み手が待つ取得 (再生の開始、シーク、先読みに追いついたとき) では期限前の取り直しをしない。
	///   まだ使える URL で先に取り、取り直し (ワーカーの解決) の分だけ音を遅らせないため。
	///   続く先読みが取り直す。期限を過ぎた URL は 403 の経路で取り直す
	/// - 期限前の取り直しは `expiry_recheck_interval` に 1 回まで
	/// - 403 なら取り直して同じ範囲を待たずに要求する。一時的な失敗 (`is_transient`) は `RETRY_DELAY` 待つ
	/// - 恒久的な失敗 (404 などの 4xx、長さの不一致)、取り直しの失敗、全長の変化は再試行せずに返す
	///
	/// # 引数
	/// - `start`: 開始バイト
	/// - `end`: 終了バイト (終端を含まない)。`start < end` であること
	/// - `prefetch`: 先読みか
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `end - start`)
	///
	/// # エラー
	/// 試行回数を使い切ったときは最後の失敗。恒久的な失敗と取り直しの失敗はその場で返す
	///
	/// # 例
	/// `let data = self.fetch_with_retry(0, 1024, true).await?;`
	async fn fetch_with_retry(
		&self,
		start: u64,
		end: u64,
		prefetch: bool,
	) -> Result<Bytes, ChunkError> {
		let attempts = self.config.attempts.max(1);
		let mut last_error = ChunkError::Timeout;
		for attempt in 0..attempts {
			let is_last = attempt + 1 == attempts;
			if attempt > 0 && !matches!(last_error, ChunkError::Forbidden) {
				sleep(RETRY_DELAY).await;
			}
			// 預けた取得先の時刻が来ていれば先に差し替える (差し替えた後の URL の期限で取り直しを判定するため)
			self.promote_pending_source();
			if let Some(expires_at) = prefetch.then(|| self.early_refresh_due()).flatten() {
				if let Err(error) = self.refresh(true).await {
					if now_secs() >= expires_at {
						return Err(error);
					}
					tracing::warn!(key = %self.key.log_label(), %error, "期限前の URL の取り直しに失敗しました。今の URL を使い続けます");
				}
			}
			self.promote_pending_source();
			self.wait_until_available().await;
			match self.fetch_once(start, end).await {
				Ok(data) => return Ok(data),
				Err(ChunkError::Forbidden) => {
					tracing::warn!(key = %self.key.log_label(), start, "403 を受けました");
					if !is_last {
						self.refresh(false).await?;
					}
					last_error = ChunkError::Forbidden;
				}
				Err(error) => {
					tracing::warn!(key = %self.key.log_label(), start, attempt, %error, "チャンクの取得に失敗しました");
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

/// 取得中のチャンク。
///
/// - `prefetch` は先読みで始めた取得か。先読みの失敗は読み手が達したときに取り直す
/// - `end` は取得する範囲の終わり (含まない)
struct Pending {
	start: u64,
	end: u64,
	prefetch: bool,
	task: JoinHandle<Result<Bytes, ChunkError>>,
}

/// チャンク単位で読むストリーム。`AsyncRead + AsyncSeek + AsyncMediaSource`。
///
/// 通常は `ChunkedRequest` を `Input` に変換して使う。試験では `ChunkedRequest::into_stream` で直接得る。
///
/// - 破棄すると取得中のタスクを中断する
pub struct ChunkedStream {
	fetcher: Arc<Fetcher>,
	pos: u64,
	buffer: Bytes,
	buffer_start: u64,
	pending: Option<Pending>,
}

impl ChunkedStream {
	/// `start` から始まるチャンクの取得を開始する。
	///
	/// - 同じ位置を取得中なら何もしない (先読みかどうかも始めたときのまま)
	/// - 別の位置を取得中なら中断する。中断した結果は読まない
	/// - 先読みは `chunk_size`、読み手が待つ取得は `blocking_size` だけ取得する
	///
	/// # 引数
	/// - `start`: 開始バイト。全長より小さいこと
	/// - `prefetch`: 先読みとして始めるか
	///
	/// # 例
	/// `self.request_chunk(1024, false);`
	fn request_chunk(&mut self, start: u64, prefetch: bool) {
		if self
			.pending
			.as_ref()
			.is_some_and(|pending| pending.start == start)
		{
			return;
		}
		if let Some(previous) = self.pending.take() {
			previous.task.abort();
		}
		let size = if prefetch {
			self.fetcher.chunk_size()
		} else {
			self.fetcher.blocking_size()
		};
		let end = start.saturating_add(size).min(self.fetcher.filesize);
		let task = tokio::spawn(Arc::clone(&self.fetcher).fetch(start, end, prefetch));
		self.pending = Some(Pending {
			start,
			end,
			prefetch,
			task,
		});
	}

	/// 位置を読むために待つ取得の開始バイトを返す。
	///
	/// - 取得中の範囲 (先読みを含む) が位置を含むなら、その開始バイト (取得をやり直さない)
	/// - それ以外は、位置を含む `blocking_size` の境界の開始バイト
	///
	/// # 例
	/// `let start = self.chunk_start(self.pos);`
	fn chunk_start(&self, pos: u64) -> u64 {
		if let Some(pending) = &self.pending {
			if pending.start <= pos && pos < pending.end {
				return pending.start;
			}
		}
		let size = self.fetcher.blocking_size();
		pos / size * size
	}
}

impl ChunkedStream {
	/// 失敗の記録を返す。`ChunkedRequest::failure` と同じものを共有する。
	///
	/// # 例
	/// `let failure = stream.failure();`
	pub fn failure(&self) -> ChunkFailure {
		self.fetcher.failure.clone()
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

	/// 読み取りの失敗を error ログに出し、記録して `io::Error` に包む。
	///
	/// - 取り消し (`Cancelled`) は失敗ではないため記録せず、debug ログだけにする
	///   (止めた曲を `TrackFailed` にしないため)
	///
	/// # 例
	/// `return Poll::Ready(Err(this.fail(error)));`
	fn fail(&self, error: ChunkError) -> IoError {
		if matches!(error, ChunkError::Cancelled) {
			tracing::debug!(key = %self.fetcher.key.log_label(), pos = self.pos, "取り消したチャンク入力の読み取りを終えます");
		} else {
			tracing::error!(key = %self.fetcher.key.log_label(), pos = self.pos, %error, "チャンク入力の読み取りに失敗しました");
			self.fetcher.failure.record(error.clone());
		}
		IoError::other(error)
	}
}

impl Drop for ChunkedStream {
	fn drop(&mut self) {
		if let Some(pending) = self.pending.take() {
			pending.task.abort();
		}
	}
}

impl AsyncRead for ChunkedStream {
	/// バッファから返す。無ければ現在位置のチャンクを取得して待つ。
	///
	/// - 終端以降は 0 バイト (EOF)
	/// - 取得の失敗は `ChunkError` を包んだ `io::Error`。同時に error ログを出し、`ChunkFailure` に記録する
	/// - `AsyncAdapterStream` 経由では、このエラーで非同期側が止まり、トラックは終端として終わる。
	///   失敗か終端かは `ChunkFailure` で判別する
	/// - 直接使う場合は、エラーの後の読み取りで同じチャンクの取得をやり直す
	/// - 先読みが失敗していたチャンクは、読み手が達したときに 1 回だけ取り直す。
	///   先読みは読み手より数十秒早く走るため、その間の一時的な回線断で入力を失敗させない。
	///   取り直すのは、やり直せば直りうる失敗 (`ChunkError::is_recoverable`) だけ
	/// - 取り消した後は新しい取得を始めず `Cancelled` を返す (記録しない)
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<IoResult<()>> {
		let this = self.get_mut();
		loop {
			if this.pos >= this.fetcher.filesize || buf.remaining() == 0 {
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
					&& buffer_end < this.fetcher.filesize
					&& !this.fetcher.cancel.is_cancelled()
				{
					this.request_chunk(buffer_end, true);
				}
				return Poll::Ready(Ok(()));
			}
			if this.fetcher.cancel.is_cancelled() {
				return Poll::Ready(Err(this.fail(ChunkError::Cancelled)));
			}
			let start = this.chunk_start(this.pos);
			this.request_chunk(start, false);
			let Some(pending) = this.pending.as_mut() else {
				return Poll::Ready(Err(
					this.fail(ChunkError::Task("取得タスクがありません".to_owned()))
				));
			};
			match Pin::new(&mut pending.task).poll(cx) {
				Poll::Pending => return Poll::Pending,
				Poll::Ready(joined) => {
					let prefetch = pending.prefetch;
					this.pending = None;
					let result =
						joined.unwrap_or_else(|error| Err(ChunkError::Task(error.to_string())));
					match result {
						Ok(data) => {
							this.buffer = data;
							this.buffer_start = start;
						}
						Err(error) if prefetch && error.is_recoverable() => {
							// pending を空にしたため、次の周回で先読みでない取得を始める
							tracing::warn!(key = %this.fetcher.key.log_label(), start, %error, "先読みが失敗していたため取り直します");
						}
						Err(error) => return Poll::Ready(Err(this.fail(error))),
					}
				}
			}
		}
	}
}

impl AsyncSeek for ChunkedStream {
	/// 読み取り位置を変える。取得は次の読み取りで行う。
	///
	/// # エラー
	/// 先頭より前への移動は `InvalidInput`
	fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> IoResult<()> {
		let this = self.get_mut();
		let target = match position {
			SeekFrom::Start(offset) => i128::from(offset),
			SeekFrom::Current(offset) => i128::from(this.pos) + i128::from(offset),
			SeekFrom::End(offset) => i128::from(this.fetcher.filesize) + i128::from(offset),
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
impl AsyncMediaSource for ChunkedStream {
	/// 任意の位置へシークできる。常に true。
	fn is_seekable(&self) -> bool {
		true
	}

	/// 全長 (解決結果の `filesize`) を返す。通信はしない。
	async fn byte_len(&self) -> Option<u64> {
		Some(self.fetcher.filesize)
	}
}

/// `Input` へ変換できる遅延入力。`create_async` のたびに同じ URL 領域を共有するストリームを作る。
///
/// 呼び出し方:
/// ```ignore
/// let request = ChunkedRequest::new(client, stream, resolver, ChunkConfig::from_config(&cfg));
/// let failure = request.failure();
/// let input: Input = request.into();
/// ```
pub struct ChunkedRequest {
	fetcher: Arc<Fetcher>,
	/// ミキサーの読み取りの見張り。`create_async` が作るストリームを包む
	activity: ReadActivity,
}

impl ChunkedRequest {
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
		let config_wait_max = config.available_wait_max;
		let activity = ReadActivity::labeled(stream.key.log_label());
		let fetcher = Fetcher {
			client,
			source: ArcSwap::from_pointee(Source::from_stream(&stream)),
			key: stream.key,
			format_id: stream.format_id,
			filesize: stream.filesize,
			refresher,
			config,
			expiry: ExpiryGate::new(),
			ready_at_ms: AtomicI64::new(ready_at_ms(stream.available_at, config_wait_max)),
			pending_source: ArcSwapOption::empty(),
			failure: ChunkFailure::default(),
			cancel: ChunkCancel::new(),
		};
		Self {
			fetcher: Arc::new(fetcher),
			activity,
		}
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
		self.fetcher.failure.clone()
	}

	/// 取り消しの口を返す。`Input` に変換する前に取っておき、曲を止めるときに `cancel` を呼ぶ。
	///
	/// - この入力から作ったすべてのストリームの取得を取り消す
	///
	/// # 例
	/// `let cancel = request.cancel_handle(); let input: Input = request.into();`
	pub fn cancel_handle(&self) -> ChunkCancel {
		self.fetcher.cancel.clone()
	}

	/// 先頭位置のストリームを作る。通信はしない。
	///
	/// # 例
	/// `let stream = self.make_stream();`
	fn make_stream(&self) -> ChunkedStream {
		ChunkedStream {
			fetcher: Arc::clone(&self.fetcher),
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
	pub fn into_stream(self) -> ChunkedStream {
		self.make_stream()
	}
}

#[async_trait]
impl Compose for ChunkedRequest {
	/// 同期での作成は扱わない。`should_create_async` が true のため呼ばれない。
	///
	/// # エラー
	/// 常に `AudioStreamError::Unsupported`
	fn create(&mut self) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		Err(AudioStreamError::Unsupported)
	}

	/// ストリームを `AsyncAdapterStream` で包んで返す。通信は最初の読み取りで行う。
	///
	/// - ミキサーが読むのはアダプターのため、その外側を読み取りの見張り (`WatchedSource`) で包む
	///
	/// # エラー
	/// 全長が 0 なら `AudioStreamError::Fail(ChunkError::Empty)`。`ChunkFailure` にも記録する
	async fn create_async(
		&mut self,
	) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		if self.fetcher.filesize == 0 {
			tracing::error!(key = %self.fetcher.key.log_label(), "全長 0 のストリームは再生できません");
			self.fetcher.failure.record(ChunkError::Empty);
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

impl From<ChunkedRequest> for Input {
	/// 遅延入力 (`Input::Lazy`) に変換する。
	///
	/// # 例
	/// `let input: Input = request.into();`
	fn from(request: ChunkedRequest) -> Self {
		Input::Lazy(Box::new(request))
	}
}

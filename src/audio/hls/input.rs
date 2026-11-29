//! 断片の目録から 1 つの断片化していない MP4 を組み立てて見せる Songbird の入力。
//!
//! 仮想のファイル:
//! - 並びは「組み直した `ftyp` + `moov` + `mdat` の見出し (`HlsIndex::head`)、断片 0 の中身、断片 1 の中身、…」。
//!   全長は `HlsIndex::total_len` (`byte_len` と `SeekFrom::End` に使う)
//! - 見出しの範囲の読み取りはメモリから返す (通信しない)
//! - 中身の読み取りは、その断片のファイルの中身の位置へ Range で取る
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
//! - 取り消し (`ChunkCancel`)・失敗の記録 (`ChunkFailure`)・読み取りの見張り (`ReadActivity`) は `ChunkedRequest` と同じ型を使い、
//!   音声のバックエンドからは同じに見える。取り消しは失敗として記録しない
//! - 一覧と断片の URL は署名を含むため、ログにもエラーにも URL を出さない
//!
//! 注意:
//! - 取得中のタスクは 1 つだけ持つ。別のチャンクを要求するときは前のタスクを中断し、その結果は読まない
//! - `available_at` (YouTube の URL の待ち) は扱わない。SoundCloud の解決結果には無いため
//! - 解決結果の `http_headers` は付けない。目録を作る取得 (`build_index`) と同じ要求にそろえるため
//!
//! 呼び出し方:
//! ```ignore
//! let request = HlsRequest::new(
//!     client, stream, index, resolver,
//!     ChunkConfig::from_config(&cfg), HlsRefreshConfig::from_config(&cfg),
//! );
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

use arc_swap::ArcSwap;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use reqwest::header::{CONTENT_RANGE, RANGE};
use reqwest::{Client, StatusCode};
use songbird::input::{
	AsyncAdapterStream, AsyncMediaSource, AudioStream, AudioStreamError, Compose, Input,
};
use symphonia::core::io::MediaSource;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

use super::index::{expires_of, parse_content_range};
use super::{fetch_playlist, HlsError, HlsIndex, HostPolicy};
use crate::audio::chunked::{
	ChunkCancel, ChunkConfig, ChunkError, ChunkFailure, UrlRefresher, ADAPTER_BUFFER,
	PREFETCH_DENOMINATOR, PREFETCH_NUMERATOR, RETRY_DELAY,
};
use crate::audio::watch::{ReadActivity, WatchedSource};
use crate::config::Config;
use crate::db::now_secs;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};

/// 本番で一覧と断片に https を求めるか。試験は `HostPolicy::new(.., false)` を直接渡す。
const REQUIRE_HTTPS: bool = true;

/// 一覧の取り直しの設定。
#[derive(Debug, Clone)]
pub struct HlsRefreshConfig {
	/// 一覧と断片の URL の判定
	pub policy: HostPolicy,
	/// 取り直した一覧の断片の数の上限
	pub max_segments: u32,
	/// 一覧の取得 (送信から本文の読み終わりまで) の上限。`UrlRefresher::refresh` の上限 (`refresh_timeout`) とは別に数える
	pub playlist_timeout: Duration,
}

impl HlsRefreshConfig {
	/// 設定から作る。
	///
	/// - 判定は `soundcloud.segment_hosts` で、https だけを許す
	/// - 断片の数の上限は `soundcloud.max_segments` (目録を作るときと同じ)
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
	/// `let hls = HlsRefreshConfig::from_config(&cfg);`
	pub fn from_config(config: &Config) -> Self {
		Self {
			policy: HostPolicy::new(config.soundcloud.segment_hosts.clone(), REQUIRE_HTTPS),
			max_segments: config.soundcloud.max_segments,
			playlist_timeout: Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
		}
	}
}

/// 断片の取得先。取り直すたびに丸ごと差し替える。
struct SegmentSources {
	/// 取り直した断片の URL (一覧の順)。None は目録の URL を使う (URL を写して持たないため)
	urls: Option<Vec<Url>>,
	/// 断片の URL の `expires` の一番早い値 (UNIX 秒)。無ければ None
	expires_at: Option<i64>,
}

/// 取得の共有部分。ストリームと取得タスクが `Arc` で共有する。
struct HlsFetcher {
	client: Client,
	key: TrackKey,
	format_id: String,
	index: Arc<HlsIndex>,
	sources: ArcSwap<SegmentSources>,
	refresher: Arc<dyn UrlRefresher>,
	chunk: ChunkConfig,
	hls: HlsRefreshConfig,
	/// 期限前の取り直しを次に試みてよい時刻 (UNIX 秒)
	next_expiry_check: AtomicI64,
	failure: ChunkFailure,
	cancel: ChunkCancel,
}

impl HlsFetcher {
	/// 先読みの 1 回の取得量を返す。
	///
	/// # 戻り値
	/// `chunk_size`。0 の設定でも止まらないよう 1 以上にする
	///
	/// # 例
	/// `let end = start + fetcher.chunk_size();`
	fn chunk_size(&self) -> u64 {
		self.chunk.chunk_size.max(1)
	}

	/// 読み手が待つ取得の大きさを返す。
	///
	/// # 戻り値
	/// `initial_chunk_size`。0 または `chunk_size` 以上なら `chunk_size`
	///
	/// # 例
	/// `let size = fetcher.blocking_size();`
	fn blocking_size(&self) -> u64 {
		match self.chunk.initial_chunk_size {
			0 => self.chunk_size(),
			size => size.min(self.chunk_size()),
		}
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

	/// 断片の今の URL を返す。取り直していれば取り直した URL。
	///
	/// # 例
	/// `let url = self.url_of(3)?;`
	fn url_of(&self, segment: usize) -> Option<Url> {
		let sources = self.sources.load();
		match &sources.urls {
			Some(urls) => urls.get(segment).cloned(),
			None => self.index.segments().get(segment).map(|s| s.url().clone()),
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
	/// `if let Some(expires_at) = self.refresh_due(prefetch) { ... }`
	fn refresh_due(&self, prefetch: bool) -> Option<i64> {
		let expires_at = self.sources.load().expires_at?;
		let margin = if prefetch {
			i64::try_from(self.chunk.refresh_margin.as_secs()).unwrap_or(i64::MAX)
		} else {
			0
		};
		let now = now_secs();
		if now.saturating_add(margin) < expires_at {
			return None;
		}
		let next = self.next_expiry_check.load(Ordering::Relaxed);
		if now < next {
			return None;
		}
		let interval =
			i64::try_from(self.chunk.expiry_recheck_interval.as_secs()).unwrap_or(i64::MAX);
		// 先読みと並んで呼ばれても 1 回だけ取り直す
		self.next_expiry_check
			.compare_exchange(
				next,
				now.saturating_add(interval),
				Ordering::Relaxed,
				Ordering::Relaxed,
			)
			.ok()?;
		Some(expires_at)
	}

	/// 一覧を取り直し、断片の URL を差し替える。見出しは取り直さない。
	///
	/// - `UrlRefresher` で一覧の URL を得る (上限は `refresh_timeout`)。一覧の取得は `fetch_playlist` (上限は `playlist_timeout`)
	/// - 断片の数と各断片の `EXTINF` が目録と同じときだけ差し替える
	///
	/// # エラー
	/// - `Refresh`: `UrlRefresher` の失敗。打ち切りは `Refresh(ResolveError::Timeout)`
	/// - `Hls`: 一覧の URL が読めない (`UnexpectedShape`)・許可の外 (`HostNotAllowed`)、一覧の取得や読み取りの失敗
	/// - `PlaylistChanged`: 断片の数か `EXTINF` が目録と違う。URL は差し替えない
	///
	/// # 例
	/// `self.refresh().await?;`
	async fn refresh(&self) -> Result<(), ChunkError> {
		let fresh = timeout(
			self.chunk.refresh_timeout,
			self.refresher.refresh(&self.key, &self.format_id),
		)
		.await
		.map_err(|_| ChunkError::Refresh(ResolveError::Timeout))?
		.map_err(ChunkError::Refresh)?;
		let url = Url::parse(&fresh.url)
			.map_err(|_| ChunkError::Hls(HlsError::UnexpectedShape("invalid playlist url")))?;
		let playlist = fetch_playlist(
			&self.client,
			&url,
			&self.hls.policy,
			self.hls.max_segments,
			self.hls.playlist_timeout,
		)
		.await
		.map_err(ChunkError::Hls)?;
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
		let urls: Vec<Url> = playlist
			.into_segments()
			.into_iter()
			.map(|segment| segment.into_parts().0)
			.collect();
		let expires_at = urls.iter().filter_map(expires_of).min();
		self.sources.store(Arc::new(SegmentSources {
			urls: Some(urls),
			expires_at,
		}));
		tracing::info!(key = %self.key.log_label(), "断片の URL を取り直しました");
		Ok(())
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
	/// `Hls` (許可の外の URL、転送された、`Content-Range` が読めない・範囲が違う)
	///
	/// # 例
	/// `let data = self.fetch_once(3, 1200, 5296).await?;`
	async fn fetch_once(&self, segment: usize, start: u64, end: u64) -> Result<Bytes, ChunkError> {
		let (Some(url), Some(indexed)) = (self.url_of(segment), self.index.segments().get(segment))
		else {
			return Err(ChunkError::Hls(HlsError::UnexpectedShape(
				"segment out of range",
			)));
		};
		if !self.hls.policy.allows(&url) {
			return Err(ChunkError::Hls(HlsError::HostNotAllowed));
		}
		let file_len = indexed.file_len();
		let expected = end - start;
		let request = self
			.client
			.get(url.clone())
			.header(RANGE, format!("bytes={start}-{}", end - 1));
		timeout(self.chunk.fetch_timeout, async {
			let mut response = request.send().await.map_err(ChunkError::request)?;
			if response.url() != &url {
				return Err(ChunkError::Hls(HlsError::HostNotAllowed));
			}
			let status = response.status();
			if status == StatusCode::FORBIDDEN {
				return Err(ChunkError::Forbidden);
			}
			if status != StatusCode::PARTIAL_CONTENT {
				return Err(ChunkError::Status(status.as_u16()));
			}
			let (range_start, range_end, total) = response
				.headers()
				.get(CONTENT_RANGE)
				.and_then(|value| value.to_str().ok())
				.and_then(parse_content_range)
				.ok_or(ChunkError::Hls(HlsError::UnexpectedShape(
					"invalid Content-Range",
				)))?;
			if total != file_len {
				return Err(ChunkError::SegmentLengthChanged {
					segment,
					old: file_len,
					new: total,
				});
			}
			if range_start != start || range_end.saturating_add(1) != end {
				return Err(ChunkError::Hls(HlsError::UnexpectedShape(
					"unexpected Content-Range",
				)));
			}
			if let Some(length) = response.content_length() {
				if length != expected {
					return Err(ChunkError::Length {
						got: length,
						expected,
					});
				}
			}
			// 範囲の大きさで確保する (expected は chunk_size 以下)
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
		})
		.await
		.map_err(|_| ChunkError::Timeout)?
	}

	/// 仮想のファイルの範囲を取得する。再試行と URL の取り直しを含み、取り消しと競わせる。
	///
	/// - 取り消されたら、取得・取り直しのどこにいても `Cancelled` で終わる
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト。断片の中身の中にあること
	/// - `end`: 終了バイト (含まない)。`start` と同じ断片の中身の終わり以下で、`start < end` であること
	/// - `prefetch`: 先読みか。期限の前の取り直しは先読みだけが行う
	///
	/// # 戻り値
	/// 取得したバイト列 (長さは `end - start`)
	///
	/// # エラー
	/// `fetch_with_retry` のエラー、取り消しは `Cancelled`
	///
	/// # 例
	/// `let data = Arc::clone(&fetcher).fetch(start, end, false).await?;`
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

	/// 仮想のファイルの範囲を取得する。再試行と URL の取り直しを含む。
	///
	/// - 試行の前に期限を確認する (`refresh_due`。`expiry_recheck_interval` に 1 回まで)。先読みは期限が近ければ、
	///   読み手が待つ取得は期限を過ぎていれば、先に一覧を取り直す。
	///   期限前に取り直しが失敗したら警告して今の URL を使い続ける (まだ使えるため)。期限を過ぎていれば失敗を返す
	/// - 403 なら取り直して同じ範囲を待たずに要求する。一時的な失敗 (`is_transient`) は `RETRY_DELAY` 待つ
	/// - 恒久的な失敗 (3xx・404 などの状態、長さの不一致、断片の全長の変化)、取り直しの失敗は再試行せずに返す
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
	/// 試行回数を使い切ったときは最後の失敗。範囲が 1 つの断片の中身に収まらなければ `Hls(UnexpectedShape)`
	///
	/// # 例
	/// `let data = self.fetch_with_retry(start, end, true).await?;`
	async fn fetch_with_retry(
		&self,
		start: u64,
		end: u64,
		prefetch: bool,
	) -> Result<Bytes, ChunkError> {
		let (segment, file_start, file_end) =
			self.file_range(start, end)
				.ok_or(ChunkError::Hls(HlsError::UnexpectedShape(
					"range outside segment payload",
				)))?;
		let attempts = self.chunk.attempts.max(1);
		let mut last_error = ChunkError::Timeout;
		for attempt in 0..attempts {
			let is_last = attempt + 1 == attempts;
			if attempt > 0 && !matches!(last_error, ChunkError::Forbidden) {
				sleep(RETRY_DELAY).await;
			}
			if let Some(expires_at) = self.refresh_due(prefetch) {
				if let Err(error) = self.refresh().await {
					if now_secs() >= expires_at {
						return Err(error);
					}
					tracing::warn!(key = %self.key.log_label(), %error, "期限前の一覧の取り直しに失敗しました。今の URL を使い続けます");
				}
			}
			match self.fetch_once(segment, file_start, file_end).await {
				Ok(data) => return Ok(data),
				Err(ChunkError::Forbidden) => {
					tracing::warn!(key = %self.key.log_label(), segment, offset = file_start, "403 を受けました");
					if !is_last {
						self.refresh().await?;
					}
					last_error = ChunkError::Forbidden;
				}
				Err(error) => {
					tracing::warn!(key = %self.key.log_label(), segment, offset = file_start, attempt, %error, "断片の取得に失敗しました");
					if !error.is_transient() {
						return Err(error);
					}
					last_error = error;
				}
			}
		}
		Err(last_error)
	}

	/// 仮想のファイルの範囲を、断片の番号とそのファイルの中の範囲に直す。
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

/// 取得中のチャンク (仮想のファイルの範囲)。
///
/// - `prefetch` は先読みで始めた取得か。先読みの失敗は読み手が達したときに取り直す
/// - `end` は取得する範囲の終わり (含まない)
struct Pending {
	start: u64,
	end: u64,
	prefetch: bool,
	task: JoinHandle<Result<Bytes, ChunkError>>,
}

/// 目録の仮想のファイルを読むストリーム。`AsyncRead + AsyncSeek + AsyncMediaSource`。
///
/// 通常は `HlsRequest` を `Input` に変換して使う。試験では `HlsRequest::into_stream` で直接得る。
///
/// - 破棄すると取得中のタスクを中断する
pub struct HlsStream {
	fetcher: Arc<HlsFetcher>,
	pos: u64,
	buffer: Bytes,
	buffer_start: u64,
	pending: Option<Pending>,
}

impl HlsStream {
	/// 仮想のファイルの `start` から始まるチャンクの取得を開始する。
	///
	/// - 同じ位置を取得中なら何もしない (先読みかどうかも始めたときのまま)
	/// - 別の位置を取得中なら中断する。中断した結果は読まない
	/// - 先読みは `chunk_size`、読み手が待つ取得は `blocking_size` だけ取得し、断片の中身の終わりで切る
	///
	/// # 引数
	/// - `start`: 仮想のファイルの開始バイト。断片の中身の中にあること
	/// - `prefetch`: 先読みとして始めるか
	///
	/// # 戻り値
	/// 取得中なら true。`start` が断片の中身の外なら false (何もしない)
	///
	/// # 例
	/// `self.request_chunk(start, false);`
	fn request_chunk(&mut self, start: u64, prefetch: bool) -> bool {
		if self
			.pending
			.as_ref()
			.is_some_and(|pending| pending.start == start)
		{
			return true;
		}
		let Some(segment_end) = self.fetcher.segment_end(start) else {
			return false;
		};
		if let Some(previous) = self.pending.take() {
			previous.task.abort();
		}
		let size = if prefetch {
			self.fetcher.chunk_size()
		} else {
			self.fetcher.blocking_size()
		};
		let end = start.saturating_add(size).min(segment_end);
		let task = tokio::spawn(Arc::clone(&self.fetcher).fetch(start, end, prefetch));
		self.pending = Some(Pending {
			start,
			end,
			prefetch,
			task,
		});
		true
	}

	/// 位置を読むために待つ取得の開始バイトを返す。
	///
	/// - 取得中の範囲 (先読みを含む) が位置を含むなら、その開始バイト (取得をやり直さない)
	/// - それ以外は、位置を含む断片の中身の先頭から数えた `blocking_size` の境界の開始バイト
	///
	/// # 戻り値
	/// 開始バイト。位置が断片の中身の外なら None
	///
	/// # 例
	/// `let start = self.chunk_start(self.pos)?;`
	fn chunk_start(&self, pos: u64) -> Option<u64> {
		if let Some(pending) = &self.pending {
			if pending.start <= pos && pos < pending.end {
				return Some(pending.start);
			}
		}
		let segment = self
			.fetcher
			.index
			.segments()
			.get(self.fetcher.segment_at(pos)?)?;
		let size = self.fetcher.blocking_size();
		let offset = pos - segment.virtual_offset();
		Some(segment.virtual_offset() + offset / size * size)
	}

	/// 失敗の記録を返す。`HlsRequest::failure` と同じものを共有する。
	///
	/// # 例
	/// `let failure = stream.failure();`
	pub fn failure(&self) -> ChunkFailure {
		self.fetcher.failure.clone()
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
			tracing::debug!(key = %self.fetcher.key.log_label(), pos = self.pos, "取り消した HLS の入力の読み取りを終えます");
		} else {
			tracing::error!(key = %self.fetcher.key.log_label(), pos = self.pos, %error, "HLS の入力の読み取りに失敗しました");
			self.fetcher.failure.record(error.clone());
		}
		IoError::other(error)
	}
}

impl Drop for HlsStream {
	fn drop(&mut self) {
		if let Some(pending) = self.pending.take() {
			pending.task.abort();
		}
	}
}

impl AsyncRead for HlsStream {
	/// 見出しの範囲はメモリから返す。中身はバッファから返し、無ければ現在位置のチャンクを取得して待つ。
	///
	/// - 終端以降は 0 バイト (EOF)
	/// - 1 回の読み取りで見出しと中身をまたがない (見出しの終わりで短く返す)
	/// - 取得の失敗は `ChunkError` を包んだ `io::Error`。同時に error ログを出し、`ChunkFailure` に記録する。
	///   `AsyncAdapterStream` 経由ではトラックの終端に見えるため、失敗か終端かは `ChunkFailure` で判別する
	/// - 先読みが失敗していたチャンクは、読み手が達したときに 1 回だけ取り直す
	///   (やり直せば直りうる失敗 `ChunkError::is_recoverable` だけ)
	/// - 取り消した後は新しい取得を始めず `Cancelled` を返す (記録しない)。見出しの範囲は取り消した後も読める
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<IoResult<()>> {
		let this = self.get_mut();
		let index = Arc::clone(&this.fetcher.index);
		let total = index.total_len();
		let head = index.head();
		loop {
			if this.pos >= total || buf.remaining() == 0 {
				return Poll::Ready(Ok(()));
			}
			if this.pos < head.len() as u64 {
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
					&& !this.fetcher.cancel.is_cancelled()
				{
					// 断片の終わりに届いたバッファの次は、次の断片の中身の先頭 (仮想のファイルでは続きの位置)
					this.request_chunk(buffer_end, true);
				}
				return Poll::Ready(Ok(()));
			}
			if this.fetcher.cancel.is_cancelled() {
				return Poll::Ready(Err(this.fail(ChunkError::Cancelled)));
			}
			let Some(start) = this.chunk_start(this.pos) else {
				return Poll::Ready(Err(this.fail(ChunkError::Hls(HlsError::UnexpectedShape(
					"position outside segment payload",
				)))));
			};
			if !this.request_chunk(start, false) {
				return Poll::Ready(Err(this.fail(ChunkError::Hls(HlsError::UnexpectedShape(
					"position outside segment payload",
				)))));
			}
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

impl AsyncSeek for HlsStream {
	/// 読み取り位置を変える。取得は次の読み取りで行う。
	///
	/// # エラー
	/// 先頭より前への移動は `InvalidInput`
	fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> IoResult<()> {
		let this = self.get_mut();
		let target = match position {
			SeekFrom::Start(offset) => i128::from(offset),
			SeekFrom::Current(offset) => i128::from(this.pos) + i128::from(offset),
			SeekFrom::End(offset) => {
				i128::from(this.fetcher.index.total_len()) + i128::from(offset)
			}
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
impl AsyncMediaSource for HlsStream {
	/// 任意の位置へシークできる。常に true。
	fn is_seekable(&self) -> bool {
		true
	}

	/// 全長 (`HlsIndex::total_len`) を返す。通信はしない。
	async fn byte_len(&self) -> Option<u64> {
		Some(self.fetcher.index.total_len())
	}
}

/// `Input` へ変換できる遅延入力。`create_async` のたびに同じ URL 領域を共有するストリームを作る。
///
/// 呼び出し方:
/// ```ignore
/// let request = HlsRequest::new(client, stream, index, resolver, chunk, hls);
/// let failure = request.failure();
/// let input: Input = request.into();
/// ```
pub struct HlsRequest {
	fetcher: Arc<HlsFetcher>,
	/// ミキサーの読み取りの見張り。`create_async` が作るストリームを包む
	activity: ReadActivity,
}

impl HlsRequest {
	/// 入力を作る。通信はまだ行わない。
	///
	/// # 引数
	/// - `client`: HTTP のクライアント。転送をたどらない設定 (`redirect::Policy::none()`) にする
	/// - `stream`: 解決結果。取り直しに `key` と `format_id` を使う (`url` の一覧の URL は使わない)
	/// - `index`: 断片の目録 (`build_index` で作ったもの)
	/// - `refresher`: 一覧の URL の取り直しに使う
	/// - `chunk`: チャンク取得の設定 (`ChunkedRequest` と同じもの)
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
		};
		let fetcher = HlsFetcher {
			client,
			key: stream.key,
			format_id: stream.format_id,
			index,
			sources: ArcSwap::from_pointee(sources),
			refresher,
			chunk,
			hls,
			next_expiry_check: AtomicI64::new(i64::MIN),
			failure: ChunkFailure::default(),
			cancel: ChunkCancel::new(),
		};
		Self {
			fetcher: Arc::new(fetcher),
			activity: ReadActivity::new(),
		}
	}

	/// 読み取りの見張りを返す。`Input` に変換する前に取っておく。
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
	fn make_stream(&self) -> HlsStream {
		HlsStream {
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
	pub fn into_stream(self) -> HlsStream {
		self.make_stream()
	}
}

#[async_trait]
impl Compose for HlsRequest {
	/// 同期での作成は扱わない。`should_create_async` が true のため呼ばれない。
	///
	/// # エラー
	/// 常に `AudioStreamError::Unsupported`
	fn create(&mut self) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		Err(AudioStreamError::Unsupported)
	}

	/// ストリームを `AsyncAdapterStream` で包んで返す。通信は最初の中身の読み取りで行う。
	///
	/// - ミキサーが読むのはアダプターのため、その外側を読み取りの見張り (`WatchedSource`) で包む
	///
	/// # エラー
	/// 中身が無い (全長が見出しの大きさ以下) なら `AudioStreamError::Fail(ChunkError::Empty)`。`ChunkFailure` にも記録する
	async fn create_async(
		&mut self,
	) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
		let index = &self.fetcher.index;
		if index.total_len() <= index.head().len() as u64 {
			tracing::error!(key = %self.fetcher.key.log_label(), "中身の無い HLS の目録は再生できません");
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

impl From<HlsRequest> for Input {
	/// 遅延入力 (`Input::Lazy`) に変換する。
	///
	/// # 例
	/// `let input: Input = request.into();`
	fn from(request: HlsRequest) -> Self {
		Input::Lazy(Box::new(request))
	}
}

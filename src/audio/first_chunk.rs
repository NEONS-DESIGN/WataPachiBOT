//! 接続の待ちの間に取り始める、曲の最初のチャンク。
//!
//! - ボイスチャンネルへの接続を待つ間に、すぐ再生する曲の `[0, 読み手が待つ取得の大きさ)` を取り始め、
//!   曲の識別子と URL を鍵に預ける (`FirstChunks::store`)
//! - 再生の入力 (`ChunkedRequest`) を作るときに預けを取り出して渡す (`FirstChunks::take`)。
//!   入力の最初の取得は、範囲が合えば要求の代わりにその結果を使い、取得中なら終わりを待つ
//! - 取得は `ChunkedRequest` の 1 回の要求と同じ確かめ (206 と `Content-Range`、本文の長さ、上限時間) で行う
//! - 使われなかった預けは `FIRST_CHUNK_TTL` を過ぎたら捨てる。件数は `FIRST_CHUNK_MAX` まで (古いものから捨てる)。
//!   預けを捨てると、まだ終わっていない取得も止める
//! - URL には署名とクライアントの IP が入るため、ログに URL を出さない
//!
//! 呼び出し方:
//! ```ignore
//! let first_chunks = Arc::new(FirstChunks::default());
//! // 接続を待つ間
//! if let Some(chunk) = FirstChunk::spawn(&client, &stream, &config) {
//!     first_chunks.store(stream.key.clone(), stream.url.clone(), chunk);
//! }
//! // 入力を作るとき
//! let first = first_chunks.take(&stream.key, &stream.url);
//! let request = ChunkedRequest::new(client, stream, resolver, config).with_first_chunk(first);
//! ```

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use reqwest::Client;
use tokio::sync::watch;
use tokio::task::AbortHandle;

use crate::audio::chunked::{fetch_file_range, FileRange};
use crate::audio::ranged::{header_map, ChunkConfig, ChunkError};
use crate::domain::{ResolvedStream, TrackKey};

/// 使われなかった預けを捨てるまでの時間。ふつうの接続の待ち (本番で 1 秒前後) より十分に長く、URL の期限よりずっと短くする。
/// 接続が詰まってこれを超えたときは、預けを使わずに入力が取り直すだけ (正しさには響かない)。
/// 設定項目に無いため固定値にする。
pub const FIRST_CHUNK_TTL: Duration = Duration::from_secs(30);
/// 預けておく件数の上限。1 件は `initial_chunk_size` (既定 256KiB) のため、上限でも数 MiB に収まる。
/// 設定項目に無いため固定値にする。
pub const FIRST_CHUNK_MAX: usize = 8;

/// 取得の結果の受け渡し口。取得のタスクが `Some` を送る。
type ChunkResult = Option<Result<Bytes, ChunkError>>;

/// 取り始めた最初のチャンクの取得。捨てると、まだ終わっていない取得を止める。
///
/// 呼び出し方:
/// ```ignore
/// let chunk = FirstChunk::spawn(&client, &stream, &config).unwrap();
/// let result = chunk.wait().await; // 取得の結果。タスクが結果を残さずに終わったら None
/// ```
pub struct FirstChunk {
	/// 範囲の終わり (含まない)。開始は常に 0
	end: u64,
	result: watch::Receiver<ChunkResult>,
	task: AbortHandle,
}

impl FirstChunk {
	/// 解決結果の先頭 `[0, min(blocking_size, filesize))` の取得を、別のタスクで始める。待たずに返る。
	///
	/// - 範囲は再生の入力の最初の取得と同じ (`ChunkConfig::blocking_size` を全長で切る)
	/// - 要求は `fetch_file_range` (入力の 1 回の要求と同じ確かめ)。上限は `config.fetch_timeout`
	/// - tokio のランタイムの中で呼ぶ
	///
	/// # 引数
	/// - `client`: 再生の入力と同じ HTTP のクライアント (接続を使い回すため)
	/// - `stream`: すぐ再生する曲の解決結果
	/// - `config`: 再生の入力と同じチャンク取得の設定
	///
	/// # 戻り値
	/// 取得の口。全長が 0 なら None (取るものが無い)
	///
	/// # 例
	/// `let chunk = FirstChunk::spawn(&client, &stream, &config);`
	pub fn spawn(client: &Client, stream: &ResolvedStream, config: &ChunkConfig) -> Option<Self> {
		if stream.filesize == 0 {
			return None;
		}
		let end = config.blocking_size().min(stream.filesize);
		let (tx, rx) = watch::channel(None);
		let client = client.clone();
		let url = stream.url.clone();
		let headers = header_map(&stream.http_headers);
		let range = FileRange {
			start: 0,
			end,
			filesize: stream.filesize,
		};
		let fetch_timeout = config.fetch_timeout;
		let label = stream.key.log_label().into_owned();
		let handle = tokio::spawn(async move {
			let began = Instant::now();
			let result = fetch_file_range(&client, &url, &headers, range, fetch_timeout).await;
			match &result {
				Ok(_) => tracing::debug!(
					key = %label,
					elapsed_ms = began.elapsed().as_millis(),
					"最初のチャンクを取りました"
				),
				Err(error) => {
					tracing::debug!(key = %label, %error, "最初のチャンクを取れません")
				}
			}
			// 受け手が先に捨てられていても構わない (結果は使われない)
			let _ = tx.send(Some(result));
		});
		Some(Self {
			end,
			result: rx,
			task: handle.abort_handle(),
		})
	}

	/// 範囲の終わり (含まない) を返す。開始は常に 0。
	///
	/// # 例
	/// `if chunk.end() == end { ... }`
	pub fn end(&self) -> u64 {
		self.end
	}

	/// 取得が終わるまで待ち、結果を返す。終わっていればすぐ返る。
	///
	/// # 戻り値
	/// 取得の結果。取得のタスクが結果を残さずに終わった (中断された) ときは None
	///
	/// # 例
	/// `if let Some(result) = chunk.wait().await { ... }`
	pub async fn wait(mut self) -> Option<Result<Bytes, ChunkError>> {
		let value = match self.result.wait_for(Option::is_some).await {
			Ok(value) => value.clone(),
			Err(_) => None,
		};
		value
	}
}

impl Drop for FirstChunk {
	/// まだ終わっていない取得を止める。終わっていれば何もしない。
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// 預け 1 件。
struct Entry {
	key: TrackKey,
	url: String,
	stored: Instant,
	chunk: FirstChunk,
}

/// 曲の識別子と URL を鍵に、取り始めた最初のチャンクを預かる。音声のバックエンドが 1 つ持つ。
///
/// - 期限 (`ttl`) を過ぎた預けは、預けたときに起こすタスクが捨てる。取り出しと預けのときにも捨てる
/// - 件数の上限 (`max`) を超えたら古いものから捨てる。同じ曲を預け直したら前のものを捨てる
///
/// 呼び出し方:
/// ```ignore
/// let first_chunks = Arc::new(FirstChunks::default());
/// first_chunks.store(key, url, chunk);
/// let chunk = first_chunks.take(&key, &url);
/// ```
pub struct FirstChunks {
	ttl: Duration,
	max: usize,
	entries: Mutex<VecDeque<Entry>>,
}

impl Default for FirstChunks {
	/// 期限 `FIRST_CHUNK_TTL`、件数 `FIRST_CHUNK_MAX` で作る。
	fn default() -> Self {
		Self::with_limits(FIRST_CHUNK_TTL, FIRST_CHUNK_MAX)
	}
}

impl FirstChunks {
	/// 期限と件数の上限を指定して作る。試験は短い期限で作る。
	///
	/// # 引数
	/// - `ttl`: 使われなかった預けを捨てるまでの時間
	/// - `max`: 預けておく件数の上限。0 は 1 として扱う
	///
	/// # 例
	/// `let first_chunks = FirstChunks::with_limits(Duration::from_secs(30), 8);`
	pub fn with_limits(ttl: Duration, max: usize) -> Self {
		Self {
			ttl,
			max: max.max(1),
			entries: Mutex::new(VecDeque::new()),
		}
	}

	/// 預けの一覧をロックする。毒されていても中身を使う (預けは捨ててよい付属物のため)。
	///
	/// # 例
	/// `let mut entries = self.lock();`
	fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Entry>> {
		self.entries.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// 期限を過ぎた預けを捨てる。
	///
	/// # 引数
	/// - `entries`: ロックした預けの一覧
	///
	/// # 例
	/// `self.purge_expired(&mut entries);`
	fn purge_expired(&self, entries: &mut VecDeque<Entry>) {
		entries.retain(|entry| entry.stored.elapsed() < self.ttl);
	}

	/// 最初のチャンクの取得を預ける。
	///
	/// - 同じ曲の前の預けは捨てる。件数の上限を超えたら古いものから捨てる
	/// - 期限の後に捨てるタスクを起こす (バックエンドが先に捨てられていれば何もしない)。tokio のランタイムの中で呼ぶ
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `url`: 取得先の URL (取り出すときに同じ URL であることを確かめる)
	/// - `chunk`: 取り始めた取得
	///
	/// # 例
	/// `first_chunks.store(stream.key.clone(), stream.url.clone(), chunk);`
	pub fn store(self: &Arc<Self>, key: TrackKey, url: String, chunk: FirstChunk) {
		{
			let mut entries = self.lock();
			self.purge_expired(&mut entries);
			entries.retain(|entry| entry.key != key);
			entries.push_back(Entry {
				key,
				url,
				stored: Instant::now(),
				chunk,
			});
			while entries.len() > self.max {
				entries.pop_front();
			}
		}
		let weak: Weak<Self> = Arc::downgrade(self);
		let ttl = self.ttl;
		tokio::spawn(async move {
			tokio::time::sleep(ttl).await;
			if let Some(first_chunks) = weak.upgrade() {
				let mut entries = first_chunks.lock();
				first_chunks.purge_expired(&mut entries);
			}
		});
	}

	/// 曲と URL に合う預けを取り出す。期限を過ぎたものは使わない。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `url`: 再生する解決結果の URL
	///
	/// # 戻り値
	/// 預けていた取得。無ければ None
	///
	/// # 例
	/// `let first = first_chunks.take(&stream.key, &stream.url);`
	pub fn take(&self, key: &TrackKey, url: &str) -> Option<FirstChunk> {
		let mut entries = self.lock();
		self.purge_expired(&mut entries);
		let index = entries
			.iter()
			.position(|entry| &entry.key == key && entry.url == url)?;
		entries.remove(index).map(|entry| entry.chunk)
	}

	/// 曲と URL に合う、期限の内の預けがあるか。取り出さない。
	///
	/// - 同じ曲の温めが重なったとき (先行の解決と追加の両方から呼ばれたとき)、取り始めた取得を捨てて取り直さないために使う
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `url`: 解決結果の URL
	///
	/// # 例
	/// `if first_chunks.contains(&stream.key, &stream.url) { return; }`
	pub fn contains(&self, key: &TrackKey, url: &str) -> bool {
		let mut entries = self.lock();
		self.purge_expired(&mut entries);
		entries
			.iter()
			.any(|entry| &entry.key == key && entry.url == url)
	}

	/// 預けている件数を返す。期限を過ぎてまだ捨てていないものも数える。試験と診断のためのもの。
	///
	/// # 例
	/// `assert_eq!(first_chunks.len(), 0);`
	pub fn len(&self) -> usize {
		self.lock().len()
	}

	/// 預けが無いか。
	///
	/// # 例
	/// `assert!(first_chunks.is_empty());`
	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

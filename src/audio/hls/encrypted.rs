//! 暗号化した断片を丸ごと取って解く読み方 (`HlsRequest` の中で、目録が鍵を持つときだけ使う)。
//!
//! - 断片は Range を付けずに丸ごと GET で取り、AES-128-CBC を解いて埋め草を外し、中身 (`mdat` の中) を切り出す
//! - 解いた中身は断片の番号ごとに `DECRYPTED_SEGMENTS` 個までメモリに持つ (今の断片と先読みした次の断片)
//! - 持ち分は取得先の世代 (取り直しのたびに増やす番号) に結び付け、世代が替わったら捨てる
//!   (取り直しで鍵と暗号文が替わるため、前の鍵で解いたものを混ぜない)
//! - 断片の URL・鍵・Cookie はログにもエラーの文言にも出さない
//!
//! 呼び出し方:
//! ```ignore
//! let cache = DecryptedCache::new(0);
//! if let Some(payload) = cache.get(generation, segment) { ... }
//! let payload = fetch_payload(&client, &target, cookie.as_ref(), &policy, fetch_timeout).await?;
//! cache.insert(generation, segment, payload.clone());
//! ```

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::HeaderValue;
use reqwest::{Client, StatusCode};
use tokio::time::timeout;
use url::Url;

use super::{with_cookie, HlsError, HostPolicy, IndexedSegment, PayloadPart, SegmentCipher};
use crate::audio::ranged::{read_exact_body, ChunkError};

/// 解いた中身をメモリに持つ断片の数 (今の断片と、先読みした次の断片)。
pub(crate) const DECRYPTED_SEGMENTS: usize = 2;

/// 解いた断片の中身の持ち分。入力とそのストリームの取得タスクで共有する。
///
/// - 持つのは 1 つの世代の分だけ。`reset` で世代を替えると前の世代の分を捨て、以後は古い世代の `insert` を無視する
/// - 数が上限を超えたら、いちばん長く使っていない断片から捨てる
pub(crate) struct DecryptedCache {
	inner: Mutex<CacheInner>,
}

/// 持ち分の中身。
struct CacheInner {
	/// 今の世代
	generation: u64,
	/// (断片の番号, 解いた中身)。後ろほど最近使ったもの
	entries: VecDeque<(usize, Bytes)>,
}

impl DecryptedCache {
	/// 空の持ち分を作る。
	///
	/// # 引数
	/// - `generation`: 最初の取得先の世代
	///
	/// # 例
	/// `let cache = DecryptedCache::new(0);`
	pub(crate) fn new(generation: u64) -> Self {
		Self {
			inner: Mutex::new(CacheInner {
				generation,
				entries: VecDeque::with_capacity(DECRYPTED_SEGMENTS),
			}),
		}
	}

	/// 中身を触る。毒の入った (中で panic した) 錠でも中身を使う (持ち分は捨てても困らない写しのため)。
	///
	/// # 例
	/// `let inner = self.lock();`
	fn lock(&self) -> MutexGuard<'_, CacheInner> {
		self.inner.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// 断片の解いた中身を返す。あれば最近使ったものにする。
	///
	/// # 引数
	/// - `generation`: 呼び出し側が使っている取得先の世代
	/// - `segment`: 断片の番号
	///
	/// # 戻り値
	/// 解いた中身。持っていない、または世代が違えば None
	///
	/// # 例
	/// `if let Some(payload) = cache.get(sources.generation, 3) { ... }`
	pub(crate) fn get(&self, generation: u64, segment: usize) -> Option<Bytes> {
		let mut inner = self.lock();
		if inner.generation != generation {
			return None;
		}
		let at = inner.entries.iter().position(|(s, _)| *s == segment)?;
		let entry = inner.entries.remove(at)?;
		let payload = entry.1.clone();
		inner.entries.push_back(entry);
		Some(payload)
	}

	/// 断片の解いた中身を持つ。上限を超えたら、いちばん長く使っていないものを捨てる。
	///
	/// - 世代が今の世代と違えば何もしない (取り直しの前に始めた取得の結果を混ぜない)
	///
	/// # 引数
	/// - `generation`: 中身を解いたときの取得先の世代
	/// - `segment`: 断片の番号
	/// - `payload`: 解いた中身
	///
	/// # 例
	/// `cache.insert(sources.generation, 3, payload.clone());`
	pub(crate) fn insert(&self, generation: u64, segment: usize, payload: Bytes) {
		let mut inner = self.lock();
		if inner.generation != generation {
			return;
		}
		inner.entries.retain(|(s, _)| *s != segment);
		while inner.entries.len() >= DECRYPTED_SEGMENTS {
			inner.entries.pop_front();
		}
		inner.entries.push_back((segment, payload));
	}

	/// 世代を進め、持ち分をすべて捨てる。取り直しで取得先を差し替えた後に呼ぶ。
	///
	/// - 世代は進めるだけで戻さない。取り直しが重なり、後から差し替えた側の `reset` が先に来ても、
	///   今の取得先より古い世代に戻して持ち分を使えなくすることはない
	/// - 今の世代以下の `generation` では何もしない (持ち分も捨てない)
	///
	/// # 引数
	/// - `generation`: 新しい取得先の世代
	///
	/// # 例
	/// `cache.reset(fresh.generation);`
	pub(crate) fn reset(&self, generation: u64) {
		let mut inner = self.lock();
		if generation <= inner.generation {
			return;
		}
		inner.generation = generation;
		inner.entries.clear();
	}

	/// 持っている断片の番号を、古く使った順に返す (試験と診断用)。
	///
	/// # 例
	/// `let held = cache.segments();`
	pub(crate) fn segments(&self) -> Vec<usize> {
		self.lock().entries.iter().map(|(s, _)| *s).collect()
	}
}

/// 丸ごと取って解く断片 1 つ。
pub(crate) struct WholeSegment<'a> {
	/// 断片の番号 (一覧の 0 始まりの順。IV を決めるのに使う)
	pub segment: usize,
	/// 断片の URL (ログに出さない)
	pub url: &'a Url,
	/// 目録の断片 (暗号文の全長と中身の位置)
	pub indexed: &'a IndexedSegment,
	/// 復号の器
	pub cipher: &'a SegmentCipher,
}

/// 断片を丸ごと取り、解いて中身を切り出す。1 回だけ要求する (再試行は呼び出し側)。
///
/// - 要求の前に URL を `policy` で確かめる。Range は付けない。`cookie` があれば付ける
/// - 200 だけを受け付ける (3xx を含むほかの状態は `Status`)。403 は `Forbidden`。転送はたどらない
/// - 本文 (暗号文) の大きさが目録の断片の全長 (`file_len`) と違えば `SegmentLengthChanged`
///   (`Content-Length` で分かれば本文を読む前に断る)
/// - 解いて埋め草を外した大きさが、目録の中身の終わり (最後の中身の部分の終わり) と違えば
///   `SegmentLengthChanged` (このときの `old`・`new` は平文の大きさ)
/// - `moof` + `mdat` の組が複数ある断片は、組ごとの中身をつないで返す
/// - 送信から本文の読み終わりまでを `fetch_timeout` で包む。復号は上限の外で行う (通信ではないため)
///
/// # 引数
/// - `client`: HTTP のクライアント (転送をたどらない設定)
/// - `target`: 取る断片
/// - `cookie`: `Cookie` の見出しの値 (`cookie_header` で作ったもの)。None なら付けない
/// - `policy`: URL の判定
/// - `fetch_timeout`: 1 回の取得の上限
///
/// # 戻り値
/// 断片の中身 (`payload_len` バイト)
///
/// # エラー
/// `Forbidden`、`Status`、`Request`、`Timeout`、`SegmentLengthChanged`、
/// `Source` (`HlsError`。許可の外の URL、転送された、復号の失敗)
///
/// # 例
/// ```ignore
/// let payload = fetch_payload(&client, &target, cookie.as_ref(), &policy, timeout).await?;
/// ```
pub(crate) async fn fetch_payload(
	client: &Client,
	target: &WholeSegment<'_>,
	cookie: Option<&HeaderValue>,
	policy: &HostPolicy,
	fetch_timeout: Duration,
) -> Result<Bytes, ChunkError> {
	let WholeSegment {
		segment,
		url,
		indexed,
		cipher,
	} = *target;
	if !policy.allows(url) {
		return Err(HlsError::HostNotAllowed.into());
	}
	let file_len = indexed.file_len();
	let request = with_cookie(client.get(url.clone()), cookie);
	let body = timeout(fetch_timeout, async {
		let response = request.send().await.map_err(ChunkError::request)?;
		if response.url() != url {
			return Err(HlsError::HostNotAllowed.into());
		}
		let status = response.status();
		if status == StatusCode::FORBIDDEN {
			return Err(ChunkError::Forbidden);
		}
		if status != StatusCode::OK {
			return Err(ChunkError::Status(status.as_u16()));
		}
		read_exact_body(response, file_len)
			.await
			.map_err(|error| match error {
				ChunkError::Length { got, .. } => ChunkError::SegmentLengthChanged {
					segment,
					old: file_len,
					new: got,
				},
				other => other,
			})
	})
	.await
	.map_err(|_| ChunkError::Timeout)??;
	let plain = cipher.decrypt_whole(segment, &body)?;
	let plain_end = indexed
		.parts()
		.last()
		.map_or(indexed.payload_start(), |part| {
			part.start.saturating_add(part.len)
		});
	if plain.len() as u64 != plain_end {
		return Err(ChunkError::SegmentLengthChanged {
			segment,
			old: plain_end,
			new: plain.len() as u64,
		});
	}
	join_parts(Bytes::from(plain), indexed.parts())
}

/// 解いた断片の全体から、中身の部分をつないで中身にする。部分が 1 つなら写さずに切り出す。
///
/// # 引数
/// - `plain`: 解いて埋め草を外した断片の全体
/// - `parts`: 中身の部分 (`IndexedSegment::parts`)
///
/// # 戻り値
/// 中身 (部分を順につないだもの)
///
/// # エラー
/// 部分が無い、部分が平文の外に出るとき `Source` (`HlsError::UnexpectedShape`)
///
/// # 例
/// `let payload = join_parts(Bytes::from(plain), indexed.parts())?;`
fn join_parts(plain: Bytes, parts: &[PayloadPart]) -> Result<Bytes, ChunkError> {
	let outside = || ChunkError::from(HlsError::UnexpectedShape("payload part outside segment"));
	let range = |part: &PayloadPart| -> Result<std::ops::Range<usize>, ChunkError> {
		let start = usize::try_from(part.start).map_err(|_| outside())?;
		let end = part
			.start
			.checked_add(part.len)
			.and_then(|end| usize::try_from(end).ok())
			.ok_or_else(outside)?;
		if end > plain.len() {
			return Err(outside());
		}
		Ok(start..end)
	};
	match parts {
		[] => Err(outside()),
		[only] => Ok(plain.slice(range(only)?)),
		many => {
			let mut joined = Vec::with_capacity(many.iter().map(|part| part.len as usize).sum());
			for part in many {
				joined.extend_from_slice(&plain[range(part)?]);
			}
			Ok(Bytes::from(joined))
		}
	}
}

/// 断片の中身から、断片のファイルの中の範囲を切り出す。写さずに中身を共有する。
///
/// - 位置は `payload_start() + 中身の中の位置` の形で受ける。組が複数ある断片では、中身は部分をつないだもの
///
/// # 引数
/// - `payload`: 断片の中身 (`fetch_payload` の戻り値)
/// - `indexed`: 目録の断片
/// - `file_start`: 断片のファイルの中の開始バイト。中身の中にあること
/// - `file_end`: 断片のファイルの中の終了バイト (含まない)
///
/// # 戻り値
/// 切り出したバイト列 (長さは `file_end - file_start`)
///
/// # エラー
/// 範囲が中身の外なら `Source` (`HlsError::UnexpectedShape`)
///
/// # 例
/// `let data = slice_payload(&payload, indexed, file_start, file_end)?;`
pub(crate) fn slice_payload(
	payload: &Bytes,
	indexed: &IndexedSegment,
	file_start: u64,
	file_end: u64,
) -> Result<Bytes, ChunkError> {
	let outside = || ChunkError::from(HlsError::UnexpectedShape("range outside segment payload"));
	let start = file_start
		.checked_sub(indexed.payload_start())
		.and_then(|offset| usize::try_from(offset).ok())
		.ok_or_else(outside)?;
	let end = file_end
		.checked_sub(indexed.payload_start())
		.and_then(|offset| usize::try_from(offset).ok())
		.ok_or_else(outside)?;
	if start >= end || end > payload.len() {
		return Err(outside());
	}
	Ok(payload.slice(start..end))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn cache_keeps_two_most_recent() {
		let cache = DecryptedCache::new(0);
		cache.insert(0, 1, Bytes::from_static(b"a"));
		cache.insert(0, 2, Bytes::from_static(b"b"));
		// 1 を使うと、次に捨てるのは 2
		assert_eq!(cache.get(0, 1), Some(Bytes::from_static(b"a")));
		cache.insert(0, 3, Bytes::from_static(b"c"));
		assert_eq!(cache.segments(), vec![1, 3]);
		assert!(cache.get(0, 2).is_none());
		// 同じ番号は差し替える
		cache.insert(0, 3, Bytes::from_static(b"d"));
		assert_eq!(cache.segments(), vec![1, 3]);
		assert_eq!(cache.get(0, 3), Some(Bytes::from_static(b"d")));
	}

	#[test]
	fn cache_reset_drops_old_generation() {
		let cache = DecryptedCache::new(0);
		cache.insert(0, 1, Bytes::from_static(b"a"));
		cache.reset(1);
		assert!(cache.segments().is_empty());
		assert!(cache.get(0, 1).is_none());
		// 前の世代の取得の結果は持たない
		cache.insert(0, 2, Bytes::from_static(b"b"));
		assert!(cache.segments().is_empty());
		cache.insert(1, 2, Bytes::from_static(b"c"));
		assert!(cache.get(0, 2).is_none());
		assert_eq!(cache.get(1, 2), Some(Bytes::from_static(b"c")));
	}

	#[test]
	fn cache_reset_only_moves_forward() {
		let cache = DecryptedCache::new(0);
		// 重なった取り直しで、後の世代の reset が先に来る
		cache.reset(2);
		cache.insert(2, 5, Bytes::from_static(b"e"));
		cache.reset(1);
		// 古い世代へは戻らず、持ち分も捨てない
		assert_eq!(cache.get(2, 5), Some(Bytes::from_static(b"e")));
		assert!(cache.get(1, 5).is_none());
		cache.insert(2, 6, Bytes::from_static(b"f"));
		assert_eq!(cache.segments(), vec![5, 6]);
		cache.insert(1, 7, Bytes::from_static(b"g"));
		assert_eq!(cache.segments(), vec![5, 6]);
	}
}

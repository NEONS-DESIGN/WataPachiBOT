//! 同じ鍵の同時の処理を 1 つにまとめる (single-flight)。
//! - 処理中の鍵に後から来た要求は、新しく処理せずに同じ結果を待つ
//! - 合流するのは、処理中の要求の優先度が同じか上のときだけ。利用者が待つ要求 (`Interactive`) は、
//!   処理中の先読み (`Prefetch`) に合流せず自分で処理する (先読みは待ち行列で後回しになり、待つと遅れるため)。
//!   その後に来た要求は、利用者が待つ方に合流する
//! - 処理していた側が取り消される (future が破棄される) と、合流していた要求は自分で処理し直す
//!
//! 呼び出し方:
//! ```ignore
//! let flights = SingleFlight::new();
//! let stream = flights.run(key.clone(), priority, || resolver.fetch(&key)).await;
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use tokio::sync::watch;

use crate::domain::Priority;

/// 処理中の 1 件。
struct Flight<V> {
	/// 処理している要求の番号 (処理の終わりに、自分の登録だけを外すため)
	id: u64,
	priority: Priority,
	result: watch::Receiver<Option<V>>,
}

/// 同じ鍵の同時の処理をまとめる表。
pub struct SingleFlight<K, V> {
	flights: Mutex<HashMap<K, Flight<V>>>,
	next_id: AtomicU64,
}

impl<K, V> Default for SingleFlight<K, V>
where
	K: Eq + Hash + Clone,
	V: Clone,
{
	fn default() -> Self {
		Self::new()
	}
}

impl<K, V> SingleFlight<K, V>
where
	K: Eq + Hash + Clone,
	V: Clone,
{
	/// 空の表を作る。
	///
	/// # 例
	/// `let flights: SingleFlight<TrackKey, Reply> = SingleFlight::new();`
	pub fn new() -> Self {
		Self {
			flights: Mutex::new(HashMap::new()),
			next_id: AtomicU64::new(0),
		}
	}

	/// 鍵の処理を行うか、処理中のものに合流して結果を待つ。
	///
	/// # 引数
	/// - `key`: まとめる鍵
	/// - `priority`: この要求の優先度 (合流してよいかの判断に使う)
	/// - `work`: 自分で処理するときに呼ぶ処理
	///
	/// # 戻り値
	/// 処理の結果 (合流したときは、処理した側の結果の写し)
	///
	/// # 例
	/// `let reply = flights.run(key, Priority::Interactive, || fetch()).await;`
	pub async fn run<F, Fut>(&self, key: K, priority: Priority, work: F) -> V
	where
		F: FnOnce() -> Fut,
		Fut: Future<Output = V>,
	{
		let joined = self
			.lock()
			.get(&key)
			.filter(|flight| joinable(flight.priority, priority))
			.map(|flight| flight.result.clone());
		if let Some(result) = joined {
			if let Some(value) = wait_result(result).await {
				return value;
			}
		}
		let id = self.next_id.fetch_add(1, Ordering::Relaxed);
		let (sender, receiver) = watch::channel(None);
		self.lock().insert(
			key.clone(),
			Flight {
				id,
				priority,
				result: receiver,
			},
		);
		let _leader = Leader {
			flights: self,
			key,
			id,
		};
		let value = work().await;
		// 合流した要求が無ければ送り先が無いが、構わない
		let _ = sender.send(Some(value.clone()));
		value
	}

	/// 処理中の数を返す (試験と診断のため)。
	///
	/// # 例
	/// `assert_eq!(flights.in_flight(), 0);`
	pub fn in_flight(&self) -> usize {
		self.lock().len()
	}

	/// 表のロック。毒されていても中身を使う (登録と削除だけの単純な表のため)。
	///
	/// # 例
	/// `self.lock().remove(&key);`
	fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<K, Flight<V>>> {
		self.flights.lock().unwrap_or_else(PoisonError::into_inner)
	}
}

/// 処理している側の印。破棄 (処理の終わりか取り消し) で、自分の登録だけを表から外す。
struct Leader<'a, K, V>
where
	K: Eq + Hash + Clone,
	V: Clone,
{
	flights: &'a SingleFlight<K, V>,
	key: K,
	id: u64,
}

impl<K, V> Drop for Leader<'_, K, V>
where
	K: Eq + Hash + Clone,
	V: Clone,
{
	/// 表の登録が自分のものなら外す (後から上書きした要求の登録は残す)。
	fn drop(&mut self) {
		let mut flights = self.flights.lock();
		if flights
			.get(&self.key)
			.is_some_and(|flight| flight.id == self.id)
		{
			flights.remove(&self.key);
		}
	}
}

/// 処理中の要求に合流してよいか。
///
/// - 処理中が利用者の待つ要求なら、誰でも合流する
/// - 処理中が先読みなら、先読みだけが合流する
///
/// # 例
/// `assert!(joinable(Priority::Interactive, Priority::Prefetch));`
fn joinable(running: Priority, requested: Priority) -> bool {
	running == Priority::Interactive || requested == Priority::Prefetch
}

/// 処理した側の結果を待つ。処理した側が結果を送らずに取り消されたら None。
///
/// # 例
/// `if let Some(value) = wait_result(receiver).await { return value; }`
async fn wait_result<V: Clone>(mut result: watch::Receiver<Option<V>>) -> Option<V> {
	loop {
		if let Some(value) = result.borrow_and_update().clone() {
			return Some(value);
		}
		if result.changed().await.is_err() {
			return result.borrow().clone();
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn joinable_rules() {
		assert!(joinable(Priority::Interactive, Priority::Interactive));
		assert!(joinable(Priority::Interactive, Priority::Prefetch));
		assert!(joinable(Priority::Prefetch, Priority::Prefetch));
		assert!(!joinable(Priority::Prefetch, Priority::Interactive));
	}
}

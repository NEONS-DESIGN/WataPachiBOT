//! 同じ鍵の同時の処理を 1 つにまとめる (single-flight)。
//! - 処理中の鍵に後から来た要求は、新しく処理せずに同じ結果を待つ
//! - 合流するのは、処理中の要求の優先度が同じか上のとき。利用者が待つ要求 (`Interactive`) は、
//!   待ち行列にいる先読み (`Prefetch`) に合流せず自分で処理する (先読みは待ち行列で後回しになり、待つと遅れるため)。
//!   その後に来た要求は、利用者が待つ方に合流する
//! - ただし先読みがすでにワーカーで実行中 (`DispatchMark` が立っている) なら、利用者が待つ要求も合流する
//!   (待ち行列の遅れが無く、残りの時間を待つ方が新しく解決するより速いため)
//! - 処理していた側が取り消される (future が破棄される) と、合流していた要求は自分で処理し直す
//! - 「合流するか、自分が処理する側として登録するか」は 1 回のロックの中で決める
//!   (同時に来た同じ鍵の要求が、どちらも処理する側になって同じ処理を 2 回しないため)
//!
//! 呼び出し方:
//! ```ignore
//! let flights = SingleFlight::new();
//! let stream = flights.run(key.clone(), priority, |mark| resolver.fetch(&key, mark)).await;
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::watch;

use crate::domain::Priority;

/// 処理がワーカーで実行中かの印。複製はすべて同じ印を指す。
///
/// - 処理する側が `SingleFlight::run` から受け取り、ワーカーへの要求に添える。ワーカーのプールが、
///   要求をワーカーへ渡したときに立て、別の台へ回し直す (待ち行列へ戻す) ときに下ろす
/// - 印を使わない窓口 (試験の偽物など) では立たないまま (合流の判断が今までどおりになるだけ)
///
/// # 例
/// ```
/// use watapachi_bot::resolver::single_flight::DispatchMark;
///
/// let mark = DispatchMark::default();
/// mark.set(true);
/// assert!(mark.is_set());
/// ```
#[derive(Debug, Clone, Default)]
pub struct DispatchMark(Arc<AtomicBool>);

impl DispatchMark {
	/// 実行中かを書き換える。
	///
	/// # 引数
	/// - `running`: ワーカーで実行中なら真
	///
	/// # 例
	/// `mark.set(true);`
	pub fn set(&self, running: bool) {
		self.0.store(running, Ordering::Release);
	}

	/// 実行中かを返す。
	///
	/// # 戻り値
	/// ワーカーで実行中なら真
	///
	/// # 例
	/// `if mark.is_set() { /* 合流してよい */ }`
	pub fn is_set(&self) -> bool {
		self.0.load(Ordering::Acquire)
	}
}

/// 処理中の 1 件。
struct Flight<V> {
	/// 処理している要求の番号 (処理の終わりに、自分の登録だけを外すため)
	id: u64,
	priority: Priority,
	/// 処理がワーカーで実行中か
	dispatched: DispatchMark,
	result: watch::Receiver<Option<V>>,
}

/// 処理する側として登録したときに持つもの。
struct Registration<V> {
	id: u64,
	dispatched: DispatchMark,
	sender: watch::Sender<Option<V>>,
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
	/// - 合流した先が結果を返さずに取り消されたら、合流をやめて自分で処理する (処理中の登録は上書きする)
	///
	/// # 引数
	/// - `key`: まとめる鍵
	/// - `priority`: この要求の優先度 (合流してよいかの判断に使う)
	/// - `work`: 自分で処理するときに呼ぶ処理。ワーカーで実行中かの印 (`DispatchMark`) を受け取り、
	///   ワーカーへの要求に添える (添えなければ、利用者の要求が実行中の先読みに合流しないだけ)
	///
	/// # 戻り値
	/// 処理の結果 (合流したときは、処理した側の結果の写し)
	///
	/// # 例
	/// `let reply = flights.run(key, Priority::Interactive, |mark| fetch(mark)).await;`
	pub async fn run<F, Fut>(&self, key: K, priority: Priority, work: F) -> V
	where
		F: FnOnce(DispatchMark) -> Fut,
		Fut: Future<Output = V>,
	{
		let registration = match self.join_or_register(&key, priority) {
			Ok(result) => match wait_result(result).await {
				Some(value) => return value,
				None => self.register(&key, priority),
			},
			Err(registration) => registration,
		};
		let _leader = Leader {
			flights: self,
			key,
			id: registration.id,
		};
		let value = work(registration.dispatched).await;
		// 合流した要求が無ければ送り先が無いが、構わない
		let _ = registration.sender.send(Some(value.clone()));
		value
	}

	/// 処理中の数を返す (試験と診断のため)。
	///
	/// # 例
	/// `assert_eq!(flights.in_flight(), 0);`
	pub fn in_flight(&self) -> usize {
		self.lock().len()
	}

	/// 1 回のロックの中で、合流できる処理中のものがあれば結果の受け口を返し、無ければ自分を処理する側として登録する。
	///
	/// # 引数
	/// - `key`: まとめる鍵
	/// - `priority`: この要求の優先度
	///
	/// # 戻り値
	/// 合流するなら `Ok(結果の受け口)`、処理する側になったなら `Err(登録)`
	///
	/// # 例
	/// `let role = self.join_or_register(&key, priority);`
	fn join_or_register(
		&self,
		key: &K,
		priority: Priority,
	) -> Result<watch::Receiver<Option<V>>, Registration<V>> {
		let mut flights = self.lock();
		let joined = flights
			.get(key)
			.filter(|flight| joinable(flight.priority, flight.dispatched.is_set(), priority))
			.map(|flight| flight.result.clone());
		match joined {
			Some(result) => Ok(result),
			None => Err(self.insert(&mut flights, key, priority)),
		}
	}

	/// 合流せずに、自分を処理する側として登録する (処理中の登録があれば上書きする)。
	///
	/// # 引数
	/// - `key`: まとめる鍵
	/// - `priority`: この要求の優先度
	///
	/// # 戻り値
	/// 登録
	///
	/// # 例
	/// `let registration = self.register(&key, priority);`
	fn register(&self, key: &K, priority: Priority) -> Registration<V> {
		let mut flights = self.lock();
		self.insert(&mut flights, key, priority)
	}

	/// ロックした表へ、自分を処理する側として入れる (処理中の登録があれば上書きする)。
	///
	/// # 引数
	/// - `flights`: ロックした表
	/// - `key`: まとめる鍵
	/// - `priority`: この要求の優先度
	///
	/// # 戻り値
	/// 登録
	///
	/// # 例
	/// `let registration = self.insert(&mut flights, key, priority);`
	fn insert(
		&self,
		flights: &mut HashMap<K, Flight<V>>,
		key: &K,
		priority: Priority,
	) -> Registration<V> {
		let id = self.next_id.fetch_add(1, Ordering::Relaxed);
		let (sender, receiver) = watch::channel(None);
		let dispatched = DispatchMark::default();
		flights.insert(
			key.clone(),
			Flight {
				id,
				priority,
				dispatched: dispatched.clone(),
				result: receiver,
			},
		);
		Registration {
			id,
			dispatched,
			sender,
		}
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
/// - 処理中が先読みなら、先読みは合流する。利用者の待つ要求は、先読みがワーカーで実行中のときだけ合流する
///
/// # 引数
/// - `running`: 処理中の要求の優先度
/// - `dispatched`: 処理中の要求がワーカーで実行中か
/// - `requested`: 後から来た要求の優先度
///
/// # 例
/// `assert!(joinable(Priority::Interactive, false, Priority::Prefetch));`
fn joinable(running: Priority, dispatched: bool, requested: Priority) -> bool {
	running == Priority::Interactive || requested == Priority::Prefetch || dispatched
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
		assert!(joinable(
			Priority::Interactive,
			false,
			Priority::Interactive
		));
		assert!(joinable(Priority::Interactive, false, Priority::Prefetch));
		assert!(joinable(Priority::Prefetch, false, Priority::Prefetch));
		assert!(!joinable(Priority::Prefetch, false, Priority::Interactive));
		// ワーカーで実行中の先読みには、利用者の待つ要求も合流する
		assert!(joinable(Priority::Prefetch, true, Priority::Interactive));
	}
}

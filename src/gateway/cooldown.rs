//! 同じ相手への返事の間隔をあける (メンションの連打で同じ案内を並べないため)。
//! - 鍵ごとに最後に返した時刻を覚え、間隔の内の 2 回目からは返さない
//! - 時刻は引数で受け取る。古い記録は返すたびに捨て、表が伸び続けないようにする
//!
//! 呼び出し方:
//! ```ignore
//! let mut cooldown = Cooldown::new(Duration::from_secs(10));
//! if cooldown.try_take(channel, Instant::now()) { /* 返す */ }
//! ```

use std::collections::HashMap;
use std::hash::Hash;
use std::time::{Duration, Instant};

/// 鍵ごとの返事の間隔。
#[derive(Debug)]
pub struct Cooldown<K> {
	interval: Duration,
	last: HashMap<K, Instant>,
}

impl<K: Eq + Hash> Cooldown<K> {
	/// 間隔を決めて作る。0 なら毎回返す。
	///
	/// # 例
	/// `let cooldown: Cooldown<ChannelId> = Cooldown::new(Duration::from_secs(10));`
	pub fn new(interval: Duration) -> Self {
		Self {
			interval,
			last: HashMap::new(),
		}
	}

	/// 返してよければ時刻を記録して true。前に返してから間隔の内なら false。
	///
	/// # 引数
	/// - `key`: 返す相手 (チャンネルなど)
	/// - `now`: 今の時刻
	///
	/// # 戻り値
	/// 返してよいか
	///
	/// # 例
	/// `if cooldown.try_take(channel, Instant::now()) { reply().await; }`
	pub fn try_take(&mut self, key: K, now: Instant) -> bool {
		if self.interval.is_zero() {
			return true;
		}
		let interval = self.interval;
		self.last
			.retain(|_, at| now.saturating_duration_since(*at) < interval);
		if self.last.contains_key(&key) {
			return false;
		}
		self.last.insert(key, now);
		true
	}
}

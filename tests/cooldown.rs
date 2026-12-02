//! 返事の間隔 (`gateway::cooldown::Cooldown`) の試験。

use std::time::{Duration, Instant};

use watapachi_bot::gateway::cooldown::Cooldown;

/// 試験の間隔。
const INTERVAL: Duration = Duration::from_secs(10);

/// 間隔の内の 2 回目は返さず、間隔を過ぎたら返すこと。相手ごとに別に数えること。
#[test]
fn second_reply_within_interval_is_suppressed() {
	let mut cooldown = Cooldown::new(INTERVAL);
	let t0 = Instant::now();
	assert!(cooldown.try_take("a", t0));
	assert!(!cooldown.try_take("a", t0 + Duration::from_secs(1)));
	assert!(!cooldown.try_take("a", t0 + INTERVAL - Duration::from_millis(1)));
	assert!(
		cooldown.try_take("b", t0 + Duration::from_secs(1)),
		"相手ごと"
	);
	assert!(cooldown.try_take("a", t0 + INTERVAL), "間隔を過ぎたら返す");
}

/// 間隔が 0 なら毎回返すこと。
#[test]
fn zero_interval_always_replies() {
	let mut cooldown = Cooldown::new(Duration::ZERO);
	let t0 = Instant::now();
	assert!(cooldown.try_take("a", t0));
	assert!(cooldown.try_take("a", t0));
}

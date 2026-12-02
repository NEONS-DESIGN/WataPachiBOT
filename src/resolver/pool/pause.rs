//! プール全体の一時停止 (`rate_limited` を受けたときの解決の停止) の状態と長さ。
//!
//! - `PauseGate` を `WorkerPool`、管理タスク、実行タスクで共有する
//! - 長さは `worker.rate_limit_backoff_secs` から倍々で、上限は `worker.rate_limit_backoff_max_secs`

use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::config::WorkerConfig;

/// 一時停止の長さ (純粋)。`min(base × 2^(strikes-1), max)`。
///
/// - `strikes` は 1 以上。0 は 1 と同じに扱う
/// - 桁があふれる大きさは `max` にする
///
/// # 引数
/// - `strikes`: 成功を挟まずに続いた一時停止の回数 (今回を含む)
/// - `base`: 1 回目の長さ (`worker.rate_limit_backoff_secs`)
/// - `max`: 上限 (`worker.rate_limit_backoff_max_secs`)
///
/// # 戻り値
/// 一時停止の長さ
///
/// # 例
/// ```
/// use std::time::Duration;
/// use watapachi_bot::resolver::pool::pause_duration;
///
/// let (base, max) = (Duration::from_secs(5), Duration::from_secs(60));
/// assert_eq!(pause_duration(2, base, max), Duration::from_secs(10));
/// ```
pub fn pause_duration(strikes: u32, base: Duration, max: Duration) -> Duration {
	2u32.checked_pow(strikes.saturating_sub(1))
		.and_then(|factor| base.checked_mul(factor))
		.map_or(max, |length| length.min(max))
}

/// 一時停止の状態の中身。
#[derive(Debug, Default)]
struct PauseState {
	/// 再開の時刻。過ぎていれば停止していない。
	paused_until: Option<Instant>,
	/// 成功を挟まずに続いた一時停止の回数。
	strikes: u32,
}

/// プール全体の一時停止。`WorkerPool`、管理タスク、実行タスクで共有する。
///
/// - ロックは短い読み書きだけで、await をまたがない
/// - ロックの保持中にパニックしたタスクがあっても、値を取り出して続ける。
///   各フィールドの更新は単独の代入で、壊れた値は残らない
pub(super) struct PauseGate {
	state: std::sync::Mutex<PauseState>,
	base: Duration,
	max: Duration,
}

impl PauseGate {
	/// 停止していない状態を作る。
	///
	/// # 引数
	/// - `config`: `[worker]` の設定。`rate_limit_backoff_secs` と `rate_limit_backoff_max_secs` を使う
	///
	/// # 戻り値
	/// 停止していない状態
	///
	/// # 例
	/// `let pause = Arc::new(PauseGate::new(config));`
	pub(super) fn new(config: &WorkerConfig) -> Self {
		Self {
			state: std::sync::Mutex::new(PauseState::default()),
			base: Duration::from_secs(config.rate_limit_backoff_secs),
			max: Duration::from_secs(config.rate_limit_backoff_max_secs),
		}
	}

	/// 状態のロックを取る。
	///
	/// # 戻り値
	/// ロックの保持者。await をまたいで持たないこと
	///
	/// # 例
	/// `self.lock().strikes = 0;`
	fn lock(&self) -> MutexGuard<'_, PauseState> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// 一時停止中なら再開の時刻を返す。
	///
	/// # 戻り値
	/// 再開の時刻が今より後なら `Some`
	///
	/// # 例
	/// `let until = pause.paused_until();`
	pub(super) fn paused_until(&self) -> Option<Instant> {
		let now = Instant::now();
		self.lock().paused_until.filter(|until| *until > now)
	}

	/// `rate_limited` を受けた。停止中でなければ段階を 1 つ進めて停止を始める。
	///
	/// - 停止中に届いたもの (停止の前に別の台へ送った要求の応答) は何も変えない
	/// - 時刻が表せないほど長い停止は、`base` の長さで代える
	///
	/// # 例
	/// `self.pause.on_rate_limited();`
	pub(super) fn on_rate_limited(&self) {
		let now = Instant::now();
		let mut state = self.lock();
		if state.paused_until.is_some_and(|until| until > now) {
			return;
		}
		let strikes = state.strikes.saturating_add(1);
		let length = pause_duration(strikes, self.base, self.max);
		let until = now
			.checked_add(length)
			.or_else(|| now.checked_add(self.base));
		let Some(until) = until else {
			drop(state);
			tracing::error!(strikes, "一時停止の再開の時刻を表せないため、停止しません");
			return;
		};
		state.strikes = strikes;
		state.paused_until = Some(until);
		drop(state);
		tracing::warn!(
			strikes,
			pause_secs = until.duration_since(now).as_secs(),
			"YouTube の利用制限を受けたため、解決を一時停止します"
		);
	}

	/// 一時停止の対象の要求が成功した。段階を初めに戻す。再開の時刻は変えず、期限で明ける。
	///
	/// # 例
	/// `self.pause.on_success();`
	pub(super) fn on_success(&self) {
		self.lock().strikes = 0;
	}
}

//! プールの管理タスク。待ち行列と各ワーカーの状態を持ち、要求と指示を実行タスク (`Slot`) へ割り当てる。
//!
//! - await は通知の受信だけで、送信はすべて無制限チャネルのため、他のタスクを待たない
//! - 呼び出し: `tokio::spawn(manager.run(receiver));`

use std::collections::VecDeque;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use super::pause::PauseGate;
use super::{ReplaceOutcome, ReplaceRequest, Reply, WARM_MIN_INTERVAL};
use crate::domain::{is_youtube_url, Priority, ResolveError};
use crate::resolver::protocol::WorkerRequest;
use crate::resolver::single_flight::DispatchMark;

/// 待ち行列を流れる要求。
pub(super) struct Task {
	pub(super) request: WorkerRequest,
	pub(super) priority: Priority,
	pub(super) reply: oneshot::Sender<Reply>,
	/// 死亡かタイムアウトによる再試行を使い切ったか。
	pub(super) retried: bool,
	/// 再試行で避けるワーカー。
	pub(super) avoid: Option<usize>,
	/// ワーカーで実行中かの印。実行タスクが要求をワーカーへ渡すときに立て、回し直すときに下ろす。
	pub(super) dispatched: Option<DispatchMark>,
}

/// 管理タスクへの通知。
pub(super) enum Event {
	/// 新しい要求。
	Submit(Task),
	/// ワーカーが次の要求を受けられる。
	Ready(usize),
	/// ワーカーが死に、再起動を待っている。
	Down(usize),
	/// ワーカーを起動できなかった。
	SpawnFailed(usize),
	/// 要求を待ち行列の先頭へ戻す。
	Requeue(Task),
	/// 実行タスクが終わった。
	SlotExited(usize),
	/// 空いたらワーカーを入れ替える。
	Replace {
		slot: usize,
		request: ReplaceRequest,
	},
	/// 待機中のワーカーが ping を送りたい。空いていれば許可する。
	PingDue(usize),
	/// 待機中のワーカーを温めたい。空いていて、待っている要求が無ければ 1 台に送る。
	Warm,
	/// ワーカーごとの状態を尋ねる。
	Inspect(oneshot::Sender<Vec<WorkerState>>),
	/// 全体を終了する。完了の通知先が無い場合は `None`。
	Shutdown(Option<oneshot::Sender<()>>),
}

/// 実行タスクへの指示。
pub(super) enum SlotCommand {
	/// 要求を実行する。
	Run(Task),
	/// 標準入力を閉じて入れ替える。
	Replace(ReplaceRequest),
	/// ping を送る。管理タスクはこの間ワーカーを Busy として扱う。
	Ping,
}

/// 管理タスクから見たワーカーの状態。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
	/// 起動前か再起動の待機中。間もなく `Idle` になる見込みがある。
	Starting,
	/// 要求を受けられる。
	Idle,
	/// 要求か ping を実行中。
	Busy,
	/// 入れ替え中。
	Replacing,
	/// 直近の起動に失敗した。再試行は続くが、回復の見込みを持たない。
	Failed,
	/// 実行タスクが終わった。
	Exited,
}

impl WorkerState {
	/// 要求を処理できる見込みがあるか。
	///
	/// # 戻り値
	/// `Failed` と `Exited` 以外で真
	///
	/// # 例
	/// `assert!(WorkerState::Starting.can_serve());`
	fn can_serve(self) -> bool {
		!matches!(self, WorkerState::Failed | WorkerState::Exited)
	}
}

/// 管理タスクが持つ 1 台分の情報。
pub(super) struct SlotEntry {
	pub(super) state: WorkerState,
	pub(super) commands: mpsc::UnboundedSender<SlotCommand>,
	/// 実行中の要求が終わるのを待っている入れ替え。
	pub(super) pending_replace: Option<ReplaceRequest>,
}

/// 待ち行列とワーカーの状態を持つ管理タスク。
pub(super) struct Manager {
	pub(super) slots: Vec<SlotEntry>,
	pub(super) interactive: VecDeque<Task>,
	pub(super) prefetch: VecDeque<Task>,
	pub(super) reserved: usize,
	/// `interactive` の長さの上限 (`worker.interactive_queue_limit`)。
	pub(super) interactive_limit: usize,
	pub(super) stopping: bool,
	pub(super) stop_signal: watch::Sender<bool>,
	pub(super) shutdown_waiters: Vec<oneshot::Sender<()>>,
	pub(super) pause: Arc<PauseGate>,
	/// 最後に温めを送った時刻。`WARM_MIN_INTERVAL` の間は送らない (送らなかった呼び出しは数えない)。
	pub(super) last_warm: Option<Instant>,
}

impl Manager {
	/// 全ての実行タスクが終わるまで通知を処理する。
	///
	/// # 引数
	/// - `events`: 通知の受信側
	///
	/// # 例
	/// `tokio::spawn(manager.run(receiver));`
	pub(super) async fn run(mut self, mut events: mpsc::UnboundedReceiver<Event>) {
		while let Some(event) = events.recv().await {
			self.handle(event);
			self.pump();
			if self.stopping
				&& self
					.slots
					.iter()
					.all(|slot| slot.state == WorkerState::Exited)
			{
				break;
			}
		}
		for waiter in self.shutdown_waiters {
			let _ = waiter.send(());
		}
	}

	/// 通知 1 件で状態を更新する。
	///
	/// # 引数
	/// - `event`: 通知
	///
	/// # 例
	/// `self.handle(Event::Ready(0));`
	fn handle(&mut self, event: Event) {
		match event {
			Event::Submit(task) => self.enqueue(task, false),
			Event::Requeue(task) => self.enqueue(task, true),
			Event::Ready(slot) => self.on_ready(slot),
			Event::Down(slot) => self.slots[slot].state = WorkerState::Starting,
			Event::SpawnFailed(slot) => {
				let entry = &mut self.slots[slot];
				entry.state = WorkerState::Failed;
				if let Some(request) = entry.pending_replace.take() {
					request.answer(ReplaceOutcome::Failed);
				}
			}
			Event::SlotExited(slot) => {
				let entry = &mut self.slots[slot];
				entry.state = WorkerState::Exited;
				if let Some(request) = entry.pending_replace.take() {
					request.answer(ReplaceOutcome::Stopped);
				}
			}
			Event::Replace { slot, request } => self.on_replace(slot, request),
			Event::PingDue(slot) => {
				let entry = &mut self.slots[slot];
				// 空いていない (要求を送った後など) なら見送る。次の間隔で再び届く
				if !self.stopping && entry.state == WorkerState::Idle {
					entry.state = WorkerState::Busy;
					let _ = entry.commands.send(SlotCommand::Ping);
				}
			}
			Event::Warm => self.on_warm(),
			Event::Inspect(reply) => {
				let _ = reply.send(self.slots.iter().map(|slot| slot.state).collect());
			}
			Event::Shutdown(waiter) => self.on_shutdown(waiter),
		}
	}

	/// 温めの要求を、空いているワーカー 1 台へ最も低い優先度で送る。
	///
	/// - 待ち行列に要求が残っている、空いている台が予約の数 (`prefetch_reserved_workers`) 以下、一時停止中、
	///   終了中、前に送ってから `WARM_MIN_INTERVAL` たっていないなら送らない (待たせない、待たない)
	/// - 送ったときだけ時刻を記録する (混んでいて送らなかった呼び出しで、次の温めを止めない)
	/// - 送る台は、次の利用者の要求が割り当てられる台 (番号の小さい空き台) にする
	/// - 応答は捨てる (受け口を持たない)。死亡やタイムアウトでも回し直さない
	///
	/// # 例
	/// `self.on_warm();`
	fn on_warm(&mut self) {
		let now = Instant::now();
		let recent = self
			.last_warm
			.is_some_and(|sent| now.saturating_duration_since(sent) < WARM_MIN_INTERVAL);
		if self.stopping
			|| recent
			|| !self.interactive.is_empty()
			|| !self.prefetch.is_empty()
			|| self.idle_count() <= self.reserved
			|| self.pause.paused_until().is_some()
		{
			return;
		}
		let Some(entry) = self
			.slots
			.iter_mut()
			.find(|slot| slot.state == WorkerState::Idle)
		else {
			return;
		};
		// 受け口はすぐ捨てる。結果は使わない
		let (reply, _) = oneshot::channel();
		let task = Task {
			request: WorkerRequest::Warm,
			priority: Priority::Prefetch,
			reply,
			retried: true,
			avoid: None,
			dispatched: None,
		};
		entry.state = WorkerState::Busy;
		let _ = entry.commands.send(SlotCommand::Run(task));
		self.last_warm = Some(now);
	}

	/// 要求を待ち行列へ入れる。終了中なら失敗を返す。
	///
	/// - 新しい Interactive の要求は、待ち行列が上限 (`interactive_limit`) に達していれば `Busy` で断る。
	///   取り下げた要求を先に外してから数える。再試行 (`front`) は先に受け付けた要求のため断らない
	/// # 引数
	/// - `task`: 要求
	/// - `front`: 先頭へ入れるか。再試行は先に来た要求なので先頭へ戻す
	///
	/// # 例
	/// `self.enqueue(task, false);`
	fn enqueue(&mut self, task: Task, front: bool) {
		if self.stopping {
			let _ = task.reply.send(Err(ResolveError::Unavailable));
			return;
		}
		if task.priority == Priority::Interactive && !front {
			self.interactive.retain(|queued| !queued.reply.is_closed());
			if self.interactive.len() >= self.interactive_limit {
				tracing::warn!(
					queued = self.interactive.len(),
					limit = self.interactive_limit,
					"解決の待ち行列が満杯のため、要求を断ります"
				);
				let _ = task.reply.send(Err(ResolveError::Busy));
				return;
			}
		}
		let queue = self.queue_mut(task.priority);
		if front {
			queue.push_front(task);
		} else {
			queue.push_back(task);
		}
	}

	/// ワーカーが空いた。入れ替えが待っていれば先に行う。
	///
	/// # 引数
	/// - `slot`: ワーカーの番号
	///
	/// # 例
	/// `self.on_ready(0);`
	fn on_ready(&mut self, slot: usize) {
		let entry = &mut self.slots[slot];
		match entry.pending_replace.take() {
			Some(request) => {
				entry.state = WorkerState::Replacing;
				let _ = entry.commands.send(SlotCommand::Replace(request));
			}
			None => entry.state = WorkerState::Idle,
		}
	}

	/// 入れ替えの依頼を受ける。処理中なら新規の割り当てを止めて完了を待つ。
	///
	/// # 引数
	/// - `slot`: ワーカーの番号
	/// - `request`: 依頼
	///
	/// # 例
	/// `self.on_replace(0, request);`
	fn on_replace(&mut self, slot: usize, request: ReplaceRequest) {
		let stopping = self.stopping;
		let entry = &mut self.slots[slot];
		if stopping || entry.state == WorkerState::Exited {
			request.answer(ReplaceOutcome::Stopped);
		} else if entry.state == WorkerState::Idle {
			entry.state = WorkerState::Replacing;
			let _ = entry.commands.send(SlotCommand::Replace(request));
		} else {
			// Busy と Starting は Ready で、Failed は次の Ready か SpawnFailed で決着する
			entry.pending_replace = Some(request);
		}
	}

	/// 終了を始める。待ち行列を空にし、実行タスクへ合図する。
	///
	/// # 引数
	/// - `waiter`: 完了の通知先
	///
	/// # 例
	/// `self.on_shutdown(None);`
	fn on_shutdown(&mut self, waiter: Option<oneshot::Sender<()>>) {
		self.stopping = true;
		self.shutdown_waiters.extend(waiter);
		// 受信側 (実行タスク) が全滅していると失敗するが、その場合は合図が要らない
		let _ = self.stop_signal.send(true);
		fail_all(&mut self.interactive);
		fail_all(&mut self.prefetch);
		for entry in &mut self.slots {
			if let Some(request) = entry.pending_replace.take() {
				request.answer(ReplaceOutcome::Stopped);
			}
		}
	}

	/// 実行できない要求を落とし、実行できる要求を空きワーカーへ割り当てる。
	///
	/// - Interactive を先に割り当てるため、Prefetch が追い越すことはない
	/// - 呼び出し元が取り下げた要求は実行しない
	/// - 一時停止中は対象の要求 (`is_pausable`) を、空きを待たずに `Paused` で返す
	///
	/// # 例
	/// `self.pump();`
	fn pump(&mut self) {
		if self.stopping {
			return;
		}
		self.interactive.retain(|task| !task.reply.is_closed());
		self.prefetch.retain(|task| !task.reply.is_closed());
		if let Some(retry_at) = self.pause.paused_until() {
			reject_paused(&mut self.interactive, retry_at);
			reject_paused(&mut self.prefetch, retry_at);
		}

		let capacity = self
			.slots
			.iter()
			.filter(|slot| slot.state.can_serve())
			.count();
		if capacity == 0 {
			fail_all(&mut self.interactive);
		}
		if capacity <= self.reserved {
			fail_all(&mut self.prefetch);
		}
		self.dispatch(Priority::Interactive);
		self.dispatch(Priority::Prefetch);
	}

	/// 優先度に対応する待ち行列 (読み取り用)。
	///
	/// # 引数
	/// - `priority`: 優先度
	///
	/// # 戻り値
	/// その優先度の待ち行列
	///
	/// # 例
	/// `let next = self.queue(Priority::Interactive).front();`
	fn queue(&self, priority: Priority) -> &VecDeque<Task> {
		match priority {
			Priority::Interactive => &self.interactive,
			Priority::Prefetch => &self.prefetch,
		}
	}

	/// 優先度に対応する待ち行列 (書き換え用)。
	///
	/// # 引数
	/// - `priority`: 優先度
	///
	/// # 戻り値
	/// その優先度の待ち行列
	///
	/// # 例
	/// `self.queue_mut(task.priority).push_back(task);`
	fn queue_mut(&mut self, priority: Priority) -> &mut VecDeque<Task> {
		match priority {
			Priority::Interactive => &mut self.interactive,
			Priority::Prefetch => &mut self.prefetch,
		}
	}

	/// 片方の待ち行列から、前の要求から順に割り当てる。
	///
	/// - Prefetch は割り当て前の空きが予約数を超えるときだけ実行する
	/// - 一時停止中に取り出した対象の要求 (`is_pausable`) は、ワーカーへ送らずに `Paused` で返す。
	///   `pump` の確認の後に別の台が停止を始めた場合に当たる
	///
	/// # 引数
	/// - `priority`: 対象の待ち行列
	///
	/// # 例
	/// `self.dispatch(Priority::Interactive);`
	fn dispatch(&mut self, priority: Priority) {
		let keep_free = match priority {
			Priority::Interactive => 0,
			Priority::Prefetch => self.reserved,
		};
		while self.idle_count() > keep_free {
			let Some(task) = self.queue(priority).front() else {
				break;
			};
			let Some(slot) = self.pick_slot(task) else {
				// 空いている台が無い。ループの条件で起こらないが、念のため止める
				break;
			};
			if let Some(task) = self.queue_mut(priority).pop_front() {
				if let Some(retry_at) = paused_for(&self.pause, &task.request) {
					let _ = task.reply.send(Err(ResolveError::Paused { retry_at }));
					continue;
				}
				let entry = &mut self.slots[slot];
				entry.state = WorkerState::Busy;
				// 実行タスクが消えていると要求ごと破棄され、submit は Unavailable を返す
				let _ = entry.commands.send(SlotCommand::Run(task));
			}
		}
	}

	/// 空いているワーカーの数を返す。
	///
	/// # 例
	/// `let idle = self.idle_count();`
	fn idle_count(&self) -> usize {
		self.slots
			.iter()
			.filter(|slot| slot.state == WorkerState::Idle)
			.count()
	}

	/// 要求を任せるワーカーを選ぶ。
	///
	/// - Interactive は番号の小さい台から、Prefetch は番号の大きい台から選ぶ。
	///   空いていれば Interactive は同じ台 (0 番から) を使い続け、温まった台 (読み込み済みの
	///   プレイヤーや接続) を Prefetch に取られにくくする
	/// - 再試行の要求は、空いている別のワーカーを優先する
	/// - 別の台が空いていなければ、失敗した台でも空いていれば使う。
	///   失敗した台は死亡かタイムアウトで再起動しており、`Idle` なら新しいプロセスで動いている。
	///   他の台が実行中のときに、その終わり (最大で `resolve_timeout_secs`) を待たせないため
	///
	/// # 引数
	/// - `task`: 要求
	///
	/// # 戻り値
	/// ワーカーの番号。空いている台が無い場合は `None`
	///
	/// # 例
	/// `let slot = self.pick_slot(&task);`
	fn pick_slot(&self, task: &Task) -> Option<usize> {
		let is_idle = |index: usize| self.slots[index].state == WorkerState::Idle;
		let usable = |index: &usize| Some(*index) != task.avoid && is_idle(*index);
		let mut order = 0..self.slots.len();
		let preferred = match task.priority {
			Priority::Interactive => order.find(usable),
			Priority::Prefetch => order.rev().find(usable),
		};
		preferred.or_else(|| task.avoid.filter(|avoid| is_idle(*avoid)))
	}
}

/// 待ち行列の要求をすべて `Unavailable` で終える。
///
/// # 引数
/// - `queue`: 対象の待ち行列
///
/// # 例
/// `fail_all(&mut self.prefetch);`
fn fail_all(queue: &mut VecDeque<Task>) {
	for task in queue.drain(..) {
		let _ = task.reply.send(Err(ResolveError::Unavailable));
	}
}

/// 待ち行列のうち一時停止の対象 (`is_pausable`) の要求を `Paused` で終える。対象外は順序を保って残す。
///
/// # 引数
/// - `queue`: 対象の待ち行列
/// - `retry_at`: 再開の時刻
///
/// # 例
/// `reject_paused(&mut self.interactive, retry_at);`
fn reject_paused(queue: &mut VecDeque<Task>, retry_at: Instant) {
	for task in std::mem::take(queue) {
		if is_pausable(&task.request) {
			let _ = task.reply.send(Err(ResolveError::Paused { retry_at }));
		} else {
			queue.push_back(task);
		}
	}
}

/// 一時停止の対象の要求か。
///
/// - YouTube へ問い合わせる要求が対象。`search` (検索は YouTube だけ) と、URL のホストが YouTube の
///   `resolve`・`flat_playlist`
/// - SoundCloud・Bandcamp の URL の要求は対象外。その回数制限で YouTube の再生まで止めないため
/// - 死活確認の ping と温めは対象外 (温めは一時停止中に送らない)
///
/// # 引数
/// - `request`: 要求
///
/// # 戻り値
/// 対象なら真
///
/// # 例
/// `assert!(!is_pausable(&WorkerRequest::Ping));`
pub(super) fn is_pausable(request: &WorkerRequest) -> bool {
	match request {
		WorkerRequest::Search { .. } => true,
		WorkerRequest::Resolve { url, .. } | WorkerRequest::FlatPlaylist { url, .. } => {
			is_youtube_url(url)
		}
		WorkerRequest::Ping | WorkerRequest::Warm => false,
	}
}

/// 要求を一時停止で止めるべきなら、再開の時刻を返す。
///
/// # 引数
/// - `pause`: 一時停止の状態
/// - `request`: 要求
///
/// # 戻り値
/// 止めるなら再開の時刻。送ってよいなら `None`
///
/// # 例
/// `if let Some(retry_at) = paused_for(&self.pause, &task.request) { /* Paused で返す */ }`
pub(super) fn paused_for(pause: &PauseGate, request: &WorkerRequest) -> Option<Instant> {
	if is_pausable(request) {
		pause.paused_until()
	} else {
		None
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_requests_to_youtube_are_pausable() {
		let resolve = |url: &str| WorkerRequest::Resolve {
			url: url.to_owned(),
			format_id: None,
		};
		let flat = |url: &str| WorkerRequest::FlatPlaylist {
			url: url.to_owned(),
			limit: 200,
		};
		for url in [
			"https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			"https://youtube.com/watch?v=dQw4w9WgXcQ",
			"https://m.youtube.com/watch?v=dQw4w9WgXcQ",
			"https://music.youtube.com/watch?v=dQw4w9WgXcQ",
			"https://youtu.be/dQw4w9WgXcQ",
			"https://WWW.YouTube.com/watch?v=dQw4w9WgXcQ",
		] {
			assert!(is_pausable(&resolve(url)), "{url}");
		}
		assert!(is_pausable(&flat(
			"https://www.youtube.com/playlist?list=PLx"
		)));
		for url in [
			"https://soundcloud.com/forss/flickermood",
			"https://api-v2.soundcloud.com/tracks/1",
			"https://artist.bandcamp.com/track/song",
			"https://youtube.com.evil.example/watch?v=dQw4w9WgXcQ",
			"not a url",
		] {
			assert!(!is_pausable(&resolve(url)), "{url}");
		}
		assert!(!is_pausable(&flat("https://soundcloud.com/forss/sets/ep")));
		assert!(!is_pausable(&flat("https://artist.bandcamp.com/album/ep")));
		assert!(is_pausable(&WorkerRequest::Search {
			query: "q".to_owned(),
			limit: 1,
		}));
		assert!(!is_pausable(&WorkerRequest::Ping));
	}
}

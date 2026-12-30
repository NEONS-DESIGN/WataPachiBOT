//! ワーカー 1 台を担当する実行タスク。起動、要求の実行、死活確認、再起動、入れ替えを行う。
//!
//! - 呼び出し: `tokio::spawn(slot.run());`

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, MissedTickBehavior};

use super::manager::{is_pausable, Event, SlotCommand, Task};
use super::pause::PauseGate;
use super::{ReplaceOutcome, ReplaceRequest, VersionedSpec};
use crate::domain::{ResolveError, ResolveErrorCode};
use crate::platform::job::Job;
use crate::resolver::process::{CallError, WorkerProcess};
use crate::resolver::protocol::WorkerRequest;

/// 再起動の待ち時間の初期値。運用で変える理由が無いため固定値にし、設定にしない。
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
/// 再起動の待ち時間の上限。起動に失敗し続ける環境で再試行を詰めすぎないための固定値で、設定にしない。
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// 標準入力を閉じた後、自発的な終了を待つ上限。`shutdown.timeout_secs` の内側に収める。
const EXIT_GRACE: Duration = Duration::from_secs(5);
/// ワーカーへ 1 要求の持ち時間 (秒) を渡す引数の名前。worker.py が受け取る。
const REQUEST_BUDGET_ARG: &str = "--request-budget-secs";

/// タイムアウトした要求を別の台で再試行するか。
///
/// - `flat_playlist` は再試行しない。タイムアウトの多くは長いプレイリストのページの取得で、
///   別の台でも同じだけかかる。再試行すると 2 台とも上限まで待って落とすことになる
/// - 他の要求は再試行する (1 台の一時的な不調で終わることが多い)
///
/// # 引数
/// - `request`: タイムアウトした要求
///
/// # 戻り値
/// 再試行するなら真
///
/// # 例
/// `assert!(!retries_after_timeout(&WorkerRequest::FlatPlaylist { url, limit: 200 }));`
fn retries_after_timeout(request: &WorkerRequest) -> bool {
	!matches!(request, WorkerRequest::FlatPlaylist { .. })
}

/// 再起動の待ち時間。失敗が続くと倍々に伸びる。
#[derive(Debug)]
pub(super) struct Backoff {
	next: Duration,
}

impl Backoff {
	/// 初期値の待ち時間を作る。
	///
	/// # 例
	/// `let mut backoff = Backoff::new();`
	pub(super) fn new() -> Self {
		Self {
			next: INITIAL_BACKOFF,
		}
	}

	/// 今回の待ち時間を返し、次回の分を伸ばす。
	///
	/// # 戻り値
	/// 今回の待ち時間
	///
	/// # 例
	/// `let delay = backoff.advance();`
	fn advance(&mut self) -> Duration {
		let current = self.next;
		self.next = (current * 2).min(MAX_BACKOFF);
		current
	}

	/// 初期値へ戻す。ワーカーが応答したときに呼ぶ。
	///
	/// # 例
	/// `backoff.reset();`
	fn reset(&mut self) {
		self.next = INITIAL_BACKOFF;
	}
}

/// `serve` が終わった理由。
enum Served {
	/// 全体の終了。`force` なら処理中の要求を打ち切ったので待たずに落とす。
	Stop { force: bool },
	/// ワーカーが使えなくなった。
	Failed,
	/// 入れ替え先のワーカーが ping に答えた。古いものを閉じて、こちらへ切り替える。
	Swap {
		process: Box<WorkerProcess>,
		generation: u64,
		request: ReplaceRequest,
	},
}

/// 入れ替え先のワーカーの確かめ (別のタスクで ping を待つ)。終われば、ワーカーと ping の結果を返す。
type ReplacementCheck = tokio::task::JoinHandle<(WorkerProcess, Result<Value, CallError>)>;

/// 入れ替えの途中の状態。入れ替え先を確かめている間も、古いワーカーで要求を受ける。
struct Replacement {
	check: ReplacementCheck,
	generation: u64,
	request: ReplaceRequest,
}

/// 入れ替え先の確かめが終わるのを待つ。入れ替えの途中でなければ終わらない (select の条件で除く)。
///
/// # 例
/// `checked = wait_replacement(&mut replacement), if replacement.is_some() => { ... }`
async fn wait_replacement(
	replacement: &mut Option<Replacement>,
) -> Result<(WorkerProcess, Result<Value, CallError>), tokio::task::JoinError> {
	match replacement.as_mut() {
		Some(replacement) => (&mut replacement.check).await,
		None => std::future::pending().await,
	}
}

/// 全体の終了の合図を待つ。
///
/// - 送信側が消えた場合も終了として扱う
/// - `wait_for` の戻り値は読み取りロックを持つため、ここで捨てて await をまたがせない
///
/// # 引数
/// - `signal`: 合図の受信側
///
/// # 例
/// `stopped(&mut self.stop_signal).await;`
async fn stopped(signal: &mut watch::Receiver<bool>) {
	let _ = signal.wait_for(|stop| *stop).await;
}

/// 実行タスクの終了を、パニックの場合も含めて管理タスクへ伝える。
struct ExitNotice {
	index: usize,
	events: mpsc::UnboundedSender<Event>,
}

impl Drop for ExitNotice {
	/// 終了を通知する。管理タスクが先に消えていれば何もしない。
	fn drop(&mut self) {
		let _ = self.events.send(Event::SlotExited(self.index));
	}
}

/// ワーカー 1 台を担当する実行タスク。
pub(super) struct Slot {
	pub(super) index: usize,
	pub(super) events: mpsc::UnboundedSender<Event>,
	pub(super) commands: mpsc::UnboundedReceiver<SlotCommand>,
	pub(super) stop_signal: watch::Receiver<bool>,
	pub(super) current: Arc<ArcSwap<VersionedSpec>>,
	pub(super) job: Arc<Job>,
	pub(super) timeout: Duration,
	/// 起動したワーカーが最初の ping に答えるまでの上限 (`worker.startup_timeout_secs`)。
	pub(super) startup_timeout: Duration,
	/// ワーカーへ渡す 1 要求の持ち時間 (秒)。
	pub(super) request_budget_secs: u64,
	pub(super) ping_interval: Duration,
	/// 待機中の ping の応答を待つ上限 (`worker.ping_timeout_secs`、`timeout` 以下)。
	/// 止まったワーカーを解決の上限まで待たずに見つけ、対話の要求を待たせないため
	pub(super) ping_timeout: Duration,
	pub(super) backoff: Backoff,
	/// 次の起動の確認後に完了を返す入れ替え。
	pub(super) pending_replace: Option<ReplaceRequest>,
	/// 動いているワーカーの起動方法の世代。
	pub(super) generation: Option<u64>,
	pub(super) pause: Arc<PauseGate>,
}

impl Slot {
	/// 全体の終了までワーカーの起動と実行を繰り返す。
	///
	/// # 例
	/// `tokio::spawn(slot.run());`
	pub(super) async fn run(mut self) {
		let _notice = ExitNotice {
			index: self.index,
			events: self.events.clone(),
		};
		let mut delay = None;
		// 入れ替え先へ切り替えるときの、serve の中で ping を確かめ済みのワーカーと依頼
		let mut swapped: Option<(WorkerProcess, ReplaceRequest)> = None;
		loop {
			let (mut process, request) = if let Some((process, request)) = swapped.take() {
				// 受付は入れ替えを始めたときに返してある。ここで Ready を重ねると、その後に割り当てられた
				// 要求がこの台で待っているのに、管理タスクが空きとみなして次の要求も割り当てる
				(process, Some(request))
			} else {
				if let Some(delay) = delay.take() {
					if !self.wait_backoff(delay).await {
						return;
					}
				}
				// 閉じた直後などに終了が始まっていれば、新しく起動しない。
				// 値はすぐ写し取り、読み取りロックを await へ持ち越さない
				let stop = *self.stop_signal.borrow();
				if stop {
					return;
				}
				let Some(mut process) = self.start_process() else {
					delay = Some(self.backoff.advance());
					continue;
				};
				let request = self.pending_replace.take();
				// 準備を終えて ping に答えるまで受付に入れない。この間、要求は待ち行列で待つ
				match self.verify(&mut process).await {
					Verified::Answered => {}
					Verified::Stopped => {
						process.kill().await;
						return;
					}
					Verified::NoAnswer => {
						// 落としてから返す。返った後に依頼元が環境を消しても、使用中のファイルが無い
						process.kill().await;
						if request.is_some() {
							self.notify(Event::Down(self.index));
						} else {
							// 起動の失敗と同じに扱う。動く台が無ければ待ち行列の要求を待たせ続けない
							self.notify(Event::SpawnFailed(self.index));
						}
						answer(request, ReplaceOutcome::Failed);
						delay = Some(self.backoff.advance());
						continue;
					}
				}
				self.notify(Event::Ready(self.index));
				(process, request)
			};
			// Ready の後に返す。次の台の入れ替えが始まる時点でこの台が受付に戻っている
			answer(request, ReplaceOutcome::Done);

			match self.serve(&mut process).await {
				Served::Stop { force: true } => {
					process.kill().await;
					return;
				}
				Served::Stop { force: false } => {
					process.close(EXIT_GRACE).await;
					return;
				}
				Served::Failed => {
					// 落とす前に Down を送る。強制終了の待ち (最大で数秒) の間に、待機中だった台へ
					// 新しい要求を割り当てさせないため (割り当てられた要求は wait_backoff が戻すが、その分遅れる)
					self.notify(Event::Down(self.index));
					process.kill().await;
					delay = Some(self.backoff.advance());
				}
				Served::Swap {
					process: next,
					generation,
					request,
				} => {
					// 古いものは裏で閉じる (閉じる待ちの間も、新しいワーカーで要求を受ける)
					tokio::spawn(process.close(EXIT_GRACE));
					self.generation = Some(generation);
					swapped = Some((*next, request));
				}
			}
		}
	}

	/// 管理タスクへ通知する。
	///
	/// - 管理タスクが消えているのは終了後だけなので、失敗は無視する
	///
	/// # 引数
	/// - `event`: 通知
	///
	/// # 例
	/// `self.notify(Event::Ready(self.index));`
	fn notify(&self, event: Event) {
		let _ = self.events.send(event);
	}

	/// 現在の起動方法でワーカーを起動する。
	///
	/// - 起動方法の引数の後ろに、1 要求の持ち時間 (`--request-budget-secs`) を足す
	///
	/// # 戻り値
	/// 起動したワーカー。失敗すると通知を済ませて `None` を返す
	///
	/// # 例
	/// `let process = self.start_process();`
	fn start_process(&mut self) -> Option<WorkerProcess> {
		let (current, spawned) = self.spawn_current();
		match spawned {
			Ok(process) => {
				self.generation = Some(current.generation);
				Some(process)
			}
			Err(error) => {
				tracing::error!(%error, python = %current.spec.python.display(), "ワーカーを起動できません");
				self.generation = None;
				self.notify(Event::SpawnFailed(self.index));
				answer(self.pending_replace.take(), ReplaceOutcome::Failed);
				None
			}
		}
	}

	/// 入れ替え先のワーカーを、今の起動方法で起動する (古いワーカーは動かしたまま)。
	///
	/// - `start_process` と違い、失敗を管理タスクへ知らせない (古いワーカーで受付を続けるため)
	///
	/// # 戻り値
	/// 起動したワーカーと、その起動方法の世代
	///
	/// # エラー
	/// 起動できない場合
	///
	/// # 例
	/// `let (process, generation) = self.spawn_replacement()?;`
	fn spawn_replacement(&self) -> std::io::Result<(WorkerProcess, u64)> {
		let (current, spawned) = self.spawn_current();
		Ok((spawned?, current.generation))
	}

	/// 今の起動方法の引数の後ろに 1 要求の持ち時間 (`--request-budget-secs`) を足して、ワーカーを起動する。
	///
	/// - 起動、再起動、入れ替えのすべてで使う
	///
	/// # 戻り値
	/// 使った起動方法 (世代を含む) と、起動の結果
	///
	/// # エラー
	/// 起動の失敗は戻り値の 2 番目で返す
	///
	/// # 例
	/// `let (current, spawned) = self.spawn_current();`
	fn spawn_current(&self) -> (Arc<VersionedSpec>, std::io::Result<WorkerProcess>) {
		let current = self.current.load_full();
		let mut spec = current.spec.clone();
		spec.args.extend([
			REQUEST_BUDGET_ARG.to_owned(),
			self.request_budget_secs.to_string(),
		]);
		let spawned = WorkerProcess::spawn(&spec, &self.job);
		(current, spawned)
	}

	/// 入れ替えの指示を受ける。入れ替え先を起動し、ping の確かめを別のタスクで始める。
	///
	/// - 確かめの間も古いワーカーで要求を受けるため、管理タスクへ `Ready` を返す
	/// - 起動できなければ依頼に失敗を返す (古いワーカーはそのまま)
	///
	/// # 引数
	/// - `request`: 入れ替えの依頼
	///
	/// # 戻り値
	/// 始めた入れ替え。起動できなければ None
	///
	/// # 例
	/// `replacement = self.begin_replacement(request);`
	fn begin_replacement(&self, request: ReplaceRequest) -> Option<Replacement> {
		let started = match self.spawn_replacement() {
			Ok((mut process, generation)) => {
				let limit = self.startup_timeout;
				let check = tokio::spawn(async move {
					let result = process.call(&WorkerRequest::Ping, limit).await;
					(process, result)
				});
				Some(Replacement {
					check,
					generation,
					request,
				})
			}
			Err(error) => {
				tracing::error!(slot = self.index, %error, "入れ替え先のワーカーを起動できません");
				request.answer(ReplaceOutcome::Failed);
				None
			}
		};
		self.notify(Event::Ready(self.index));
		started
	}

	/// 再起動の待ち時間を過ごす。
	///
	/// - この間に届いた要求は待ち行列へ戻す。管理タスクが `Down` を受ける前に送った分が来る
	/// - 入れ替えの指示は次の起動の確認後に完了を返す
	///
	/// # 引数
	/// - `delay`: 待ち時間
	///
	/// # 戻り値
	/// 待ち終えたら真。全体の終了で中断したら偽
	///
	/// # 例
	/// `if !self.wait_backoff(delay).await { return; }`
	async fn wait_backoff(&mut self, delay: Duration) -> bool {
		let sleep = tokio::time::sleep(delay);
		tokio::pin!(sleep);
		loop {
			tokio::select! {
				biased;
				_ = stopped(&mut self.stop_signal) => return false,
				command = self.commands.recv() => match command {
					None => return false,
					Some(SlotCommand::Run(task)) => self.notify(Event::Requeue(task)),
					// 次の起動は現在の起動方法を使うため、起動の確認後に完了を返す
					Some(SlotCommand::Replace(request)) => {
						answer(self.pending_replace.replace(request), ReplaceOutcome::Failed);
					}
					// 管理タスクが Down を受ける前に許可した分。ping する相手がいない
					Some(SlotCommand::Ping) => {}
				},
				_ = &mut sleep => return true,
			}
		}
	}

	/// 起動したワーカーが `startup_timeout` 以内に ping に答えることを確かめる。
	///
	/// - 起動、再起動、入れ替えのすべてで、受付に入る前に呼ぶ
	///
	/// # 引数
	/// - `process`: 対象のワーカー
	///
	/// # 戻り値
	/// 確認の結果
	///
	/// # 例
	/// `let verified = self.verify(&mut process).await;`
	async fn verify(&mut self, process: &mut WorkerProcess) -> Verified {
		let limit = self.startup_timeout;
		match self.call(process, &WorkerRequest::Ping, limit).await {
			None => Verified::Stopped,
			Some(Ok(_)) => {
				self.backoff.reset();
				Verified::Answered
			}
			Some(Err(error)) => {
				tracing::error!(slot = self.index, %error, "起動したワーカーが ping に答えません");
				Verified::NoAnswer
			}
		}
	}

	/// 全体の終了を見張りながら要求を 1 件実行する。
	///
	/// # 引数
	/// - `process`: 対象のワーカー
	/// - `request`: 要求
	/// - `limit`: 応答を待つ上限
	///
	/// # 戻り値
	/// 実行の結果。全体の終了で打ち切ったら `None`
	///
	/// # 例
	/// `let result = self.call(process, &WorkerRequest::Ping, self.timeout).await;`
	async fn call(
		&mut self,
		process: &mut WorkerProcess,
		request: &WorkerRequest,
		limit: Duration,
	) -> Option<Result<Value, CallError>> {
		tokio::select! {
			biased;
			_ = stopped(&mut self.stop_signal) => None,
			result = process.call(request, limit) => Some(result),
		}
	}

	/// ワーカーが使える間、指示の実行と死活確認を続ける。
	///
	/// # 引数
	/// - `process`: 対象のワーカー
	///
	/// # 戻り値
	/// 終わった理由
	///
	/// # 例
	/// `let served = self.serve(&mut process).await;`
	async fn serve(&mut self, process: &mut WorkerProcess) -> Served {
		let mut ping =
			tokio::time::interval_at(Instant::now() + self.ping_interval, self.ping_interval);
		ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
		// 入れ替え先を確かめている間の状態。確かめの間も古いワーカーで要求を受ける
		let mut replacement: Option<Replacement> = None;
		let served = loop {
			tokio::select! {
				biased;
				_ = stopped(&mut self.stop_signal) => break Served::Stop { force: false },
				checked = wait_replacement(&mut replacement), if replacement.is_some() => {
					let Some(done) = replacement.take() else {
						continue;
					};
					match checked {
						Ok((next, Ok(_))) => {
							break Served::Swap {
								process: Box::new(next),
								generation: done.generation,
								request: done.request,
							};
						}
						Ok((next, Err(error))) => {
							tracing::error!(slot = self.index, %error, "入れ替え先のワーカーが ping に答えません");
							// 落としてから返す。返った後に依頼元が環境を消しても、使用中のファイルが無い
							next.kill().await;
							done.request.answer(ReplaceOutcome::Failed);
						}
						Err(error) => {
							tracing::error!(slot = self.index, %error, "入れ替え先の確かめのタスクが異常終了しました");
							done.request.answer(ReplaceOutcome::Failed);
						}
					}
				}
				command = self.commands.recv() => match command {
					None => break Served::Stop { force: false },
					Some(SlotCommand::Replace(request)) => {
						if self.generation == Some(request.target) {
							// すでに目的の世代の起動方法で動いている (入れ替えの途中で再起動した台など)
							self.notify(Event::Ready(self.index));
							request.answer(ReplaceOutcome::Done);
						} else if replacement.is_some() {
							// 入れ替えは 1 台ずつ順に行うため、通常は来ない
							self.notify(Event::Ready(self.index));
							request.answer(ReplaceOutcome::Failed);
						} else {
							replacement = self.begin_replacement(request);
						}
					}
					Some(SlotCommand::Run(task)) => {
						if let Some(served) = self.run_task(process, task).await {
							break served;
						}
						ping.reset();
					}
					Some(SlotCommand::Ping) => {
						let limit = self.ping_timeout;
						match self.call(process, &WorkerRequest::Ping, limit).await {
							None => break Served::Stop { force: true },
							Some(Ok(_)) | Some(Err(CallError::Rejected { .. })) => {
								self.backoff.reset();
								self.notify(Event::Ready(self.index));
							}
							Some(Err(error)) => {
								tracing::warn!(%error, "ワーカーが ping に答えません");
								break Served::Failed;
							}
						}
					}
				},
				output = process.wait_for_output() => {
					match output {
						Ok(0) => tracing::warn!("待機中のワーカーが終了しました"),
						Ok(_) => tracing::warn!("ワーカーが要求の無い出力をしました"),
						Err(error) => tracing::warn!(%error, "ワーカーの標準出力を読めません"),
					}
					break Served::Failed;
				}
				// 自分で ping を始めない。空いていれば管理タスクが Busy にしてから Ping を返す。
				// こうすると ping の間に要求が割り当てられず、利用者を待たせない
				_ = ping.tick() => self.notify(Event::PingDue(self.index)),
			}
		};
		// 入れ替えの途中で終わったら、入れ替え先を止める (タスクの中止で入れ替え先は落ちる)
		if let Some(pending) = replacement.take() {
			pending.check.abort();
			match served {
				Served::Stop { .. } => pending.request.answer(ReplaceOutcome::Stopped),
				// 古いワーカーが死んだ。次の起動は今の (入れ替え先の) 起動方法で行うため、起動の確認の後に完了を返す
				// (ここで失敗を返すと、古いワーカーの不調だけで更新全体が元へ戻される)
				_ => answer(
					self.pending_replace.replace(pending.request),
					ReplaceOutcome::Failed,
				),
			}
		}
		served
	}

	/// 要求を 1 件実行し、結果を呼び出し元へ返す。
	///
	/// - 死亡とタイムアウトは 1 回だけ別の台で再試行する (一時的な不調で利用者の操作を失敗させないため)。
	///   不正な応答は再試行しない。同じ要求で別の台まで再起動させないため
	/// - `flat_playlist` のタイムアウトは再試行しない。長いプレイリストは別の台でも同じだけかかり、
	///   2 台とも落として利用者を 2 倍待たせるため
	/// - 一時停止の対象 (`is_pausable`) の `rate_limited` で一時停止を始め、対象の成功で段階を戻す。呼び出し元へ返す前と
	///   `Ready` の前に更新し、続く要求と待ち行列の要求が必ず停止を見るようにする
	/// - 実行中かの印 (`Task::dispatched`) があれば、ワーカーへ渡す前に立てる
	///
	/// # 引数
	/// - `process`: 対象のワーカー
	/// - `task`: 要求
	///
	/// # 戻り値
	/// ワーカーを続けて使えるなら `None`。使えないなら終わる理由
	///
	/// # 例
	/// `let served = self.run_task(process, task).await;`
	async fn run_task(&mut self, process: &mut WorkerProcess, task: Task) -> Option<Served> {
		let limit = self.timeout;
		if let Some(mark) = &task.dispatched {
			mark.start();
		}
		let Some(result) = self.call(process, &task.request, limit).await else {
			let _ = task.reply.send(Err(ResolveError::Unavailable));
			return Some(Served::Stop { force: true });
		};
		let pausable = is_pausable(&task.request);
		match result {
			Ok(value) => {
				if pausable {
					self.pause.on_success();
				}
				let _ = task.reply.send(Ok(value));
			}
			Err(CallError::Rejected { code, message }) => {
				if pausable && code == ResolveErrorCode::RateLimited {
					self.pause.on_rate_limited();
				}
				let _ = task.reply.send(Err(ResolveError::Worker { code, message }));
			}
			Err(CallError::Timeout) => {
				tracing::warn!(slot = self.index, "要求がタイムアウトしました");
				if retries_after_timeout(&task.request) {
					self.retry_elsewhere(task, ResolveError::Timeout);
				} else {
					let _ = task.reply.send(Err(ResolveError::Timeout));
				}
				return Some(Served::Failed);
			}
			Err(CallError::Died) => {
				tracing::warn!(slot = self.index, "処理中にワーカーが死にました");
				self.retry_elsewhere(task, ResolveError::WorkerDied);
				return Some(Served::Failed);
			}
			Err(CallError::Protocol(message)) => {
				tracing::warn!(slot = self.index, %message, "ワーカーの応答が不正です");
				let _ = task.reply.send(Err(ResolveError::Worker {
					code: ResolveErrorCode::Internal,
					message,
				}));
				return Some(Served::Failed);
			}
		}
		self.backoff.reset();
		self.notify(Event::Ready(self.index));
		None
	}

	/// 死亡かタイムアウトで終わった要求を、1 回だけ別のワーカーへ回す。
	///
	/// - 再試行を使い切っていれば `error` を返す
	/// - 再試行は待ち行列の先頭へ戻し、この台を避ける。別の台が空いていなければ、再起動したこの台で行う
	/// - 再試行の回数は死亡とタイムアウトで共通に数える (1 回の要求につき 1 回)
	///
	/// # 引数
	/// - `task`: 失敗した要求
	/// - `error`: 再試行を使い切っていたときに返すエラー
	///
	/// # 例
	/// `self.retry_elsewhere(task, ResolveError::Timeout);`
	fn retry_elsewhere(&self, mut task: Task, error: ResolveError) {
		if task.retried {
			let _ = task.reply.send(Err(error));
		} else {
			task.retried = true;
			task.avoid = Some(self.index);
			// 待ち行列へ戻るため、実行中ではなくなる。合流していた利用者の要求は合流をやめて自分で解決する
			if let Some(mark) = &task.dispatched {
				mark.requeue();
			}
			self.notify(Event::Requeue(task));
		}
	}
}

/// 入れ替えたワーカーの確認の結果。
enum Verified {
	/// ping に答えた。
	Answered,
	/// 答えなかった。
	NoAnswer,
	/// 全体の終了で打ち切った。
	Stopped,
}

/// 依頼があれば入れ替えの結果を返す。
///
/// # 引数
/// - `request`: 依頼
/// - `outcome`: 結果
///
/// # 例
/// `answer(self.pending_replace.take(), ReplaceOutcome::Failed);`
fn answer(request: Option<ReplaceRequest>, outcome: ReplaceOutcome) {
	if let Some(request) = request {
		request.answer(outcome);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_flat_playlist_skips_the_retry_after_timeout() {
		let flat = WorkerRequest::FlatPlaylist {
			url: "https://www.youtube.com/playlist?list=x".to_owned(),
			limit: 200,
		};
		assert!(!retries_after_timeout(&flat));
		let resolve = WorkerRequest::Resolve {
			url: "https://www.youtube.com/watch?v=x".to_owned(),
			format_id: None,
		};
		assert!(retries_after_timeout(&resolve));
		let search = WorkerRequest::Search {
			query: "q".to_owned(),
			limit: 1,
		};
		assert!(retries_after_timeout(&search));
		assert!(retries_after_timeout(&WorkerRequest::Ping));
	}

	#[test]
	fn backoff_doubles_up_to_the_limit_and_resets() {
		let mut backoff = Backoff::new();
		let delays: Vec<u64> = (0..7).map(|_| backoff.advance().as_secs()).collect();
		assert_eq!(delays, vec![1, 2, 4, 8, 16, 30, 30]);
		backoff.reset();
		assert_eq!(backoff.advance(), Duration::from_secs(1));
	}
}

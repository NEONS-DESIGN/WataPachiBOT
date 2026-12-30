//! ワーカーのプール。2 段の待ち行列で要求を割り当て、ワーカーの死活を管理する。
//!
//! 構成:
//! - 管理タスク 1 本 (`Manager`、`manager.rs`): 待ち行列と各ワーカーの状態を持つ。await は受信だけで、
//!   送信はすべて無制限チャネルのため、管理タスクは他のタスクを待たず、相互待ちにならない
//! - 実行タスクがワーカーごとに 1 本 (`Slot`、`slot.rs`): `WorkerProcess` を占有し、起動、要求の実行、
//!   死活確認、再起動を行う。応答は呼び出し元へ直接返す
//! - 共有するロックは一時停止の状態 (`PauseGate`、`pause.rs`) だけ。短い読み書きのみで、await をまたがない
//!
//! 温め (`warm_idle`):
//! - 空いている台が予約の数より多く、待っている要求が無いときだけ、1 台へ温めの要求 (`WorkerRequest::Warm`) を送る。
//!   混んでいれば送らず、待たない。送ってから `WARM_MIN_INTERVAL` の間は送らない
//!
//! 一時停止 (`rate_limited`):
//! - YouTube へ問い合わせる要求 (`search` と、URL が YouTube の `resolve`・`flat_playlist`) が
//!   `rate_limited` を受けたら、プール全体で解決を止める。長さは `worker.rate_limit_backoff_secs` から倍々で、上限は `worker.rate_limit_backoff_max_secs`
//! - 停止中に届いた対象の要求と、停止中に待ち行列に残っていた対象の要求は、ワーカーへ送らずに
//!   `ResolveError::Paused` で返す。ping と YouTube 以外 (SoundCloud・Bandcamp) の要求は止めない
//! - 停止中に届いた `rate_limited` (停止の前に送った要求の応答) は数えない。
//!   対象の要求が成功すると、倍々の段階を初めに戻す
//!
//! 起動の確認:
//! - 起動 (再起動、入れ替えを含む) したワーカーは、`worker.startup_timeout_secs` 以内に ping に答えてから
//!   受付に入る。ワーカーは準備 (Cookie の読み込み、常駐 Deno の準備) を終えるまで標準入力を読まないため、
//!   準備の途中で要求を送ると `resolve_timeout_secs` を超え、落として起動し直すことを繰り返す
//! - 答えなければ起動の失敗として扱い、待ち時間を置いて起動し直す。確認の間、要求は待ち行列で待つ
//! - ワーカーには 1 要求の持ち時間 (`--request-budget-secs`) を渡す。値は `resolve_timeout_secs` から
//!   `REQUEST_BUDGET_MARGIN_SECS` を引いたもの。ワーカーは予備設定と常駐 Deno の待ちをこの範囲に収め、
//!   Rust 側に打ち切られる前に失敗の応答を返す
//!
//! 要求が必ず終わることの根拠:
//! - 実行中の要求は、応答、タイムアウト、死亡のいずれかで終わる。プロセスの操作はすべて上限付き
//! - 待ち行列の要求は、起動できるワーカーが無くなると `Unavailable` で、一時停止が始まると
//!   `Paused` で終わる
//! - Prefetch は、予約を残して実行できる台数が無くなると `Unavailable` で終わる
//! - 終了時は待ち行列を空にする。行き先を失った要求は応答の送信側が破棄され、
//!   `submit` が `Unavailable` を返す
//!
//! 呼び出し方:
//! ```no_run
//! # use std::sync::Arc;
//! # use watapachi_bot::{config::WorkerConfig, platform::job::Job, resolver::process::WorkerSpec};
//! # async fn example(spec: WorkerSpec, config: WorkerConfig, job: Arc<Job>
//! # ) -> Result<(), watapachi_bot::domain::ResolveError> {
//! use watapachi_bot::domain::Priority;
//! use watapachi_bot::resolver::pool::{WorkerClient, WorkerPool};
//! use watapachi_bot::resolver::protocol::WorkerRequest;
//!
//! let pool = WorkerPool::start(spec, &config, job);
//! let pong = pool.submit(WorkerRequest::Ping, Priority::Interactive).await?;
//! pool.shutdown().await;
//! # Ok(())
//! # }
//! ```

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio::time::Instant;

use crate::config::WorkerConfig;
use crate::domain::{Priority, ResolveError};
use crate::platform::job::Job;
use crate::resolver::process::WorkerSpec;
use crate::resolver::protocol::WorkerRequest;
use crate::resolver::single_flight::DispatchMark;

mod manager;
mod pause;
mod slot;

pub use manager::WorkerState;
use manager::{paused_for, Event, Manager, SlotEntry, Task};
pub use pause::pause_duration;
use pause::PauseGate;
use slot::{Backoff, Slot};

/// `resolve_timeout_secs` から差し引いて、ワーカーへ渡す 1 要求の持ち時間を作る余裕 (秒)。
///
/// - ワーカーが持ち時間を使い切って失敗の応答を書いてから、Rust 側が受け取るまでの時間に充てる
///   (応答の直列化とパイプの転送、Windows でのスレッドの切り替え。大きな応答は 1 秒近くかかった)
/// - 余裕が無いと、ワーカーが応答する直前に Rust 側が打ち切ってワーカーを落とす。落とすと
///   ワーカー内の常駐 Deno の失敗の数も消え、同じ待ちを繰り返す
/// - `worker.resolve_timeout_secs` はこの値より大きいことを設定の検証で求める
pub const REQUEST_BUDGET_MARGIN_SECS: u64 = 2;
/// 温め (`WorkerPool::warm_idle`) を送る間隔の下限。この間に何度呼ばれても、送るのは 1 回にする。
///
/// - ワーカーは前の通信から 60 秒 (worker.py の IDLE_RESET_SECONDS) あくまで接続を張り直さないため、
///   それより短い間隔で温めても何もしない。人の出入りが続いても YouTube へ送る要求を増やさないための固定値で、設定にしない
pub const WARM_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// 要求への応答。
type Reply = Result<Value, ResolveError>;
/// 入れ替え 1 台分の結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplaceOutcome {
	/// 新しいワーカーが ping に答えた。または入れ替える必要が無かった。
	Done,
	/// 起動か ping に失敗した。
	Failed,
	/// 全体の終了で中断した。
	Stopped,
}

/// 1 台の入れ替えの依頼。
struct ReplaceRequest {
	ack: oneshot::Sender<ReplaceOutcome>,
	/// 入れ替えの目的の世代。この世代の起動方法で動いている台は入れ替えずに `Done` を返す。
	///
	/// - 入れ替えの途中で死亡やタイムアウトで再起動した台は、すでに新しい起動方法で動いている。
	///   もう一度入れ替えると、要求を受けられない時間と Python の起動の費用が無駄になる
	/// - 巻き戻しでは元の世代を指定し、元の起動方法で動いている台を再起動しない
	target: u64,
}

impl ReplaceRequest {
	/// 結果を返す。依頼元が取り下げていれば何もしない。
	///
	/// # 引数
	/// - `outcome`: 結果
	///
	/// # 例
	/// `request.answer(ReplaceOutcome::Done);`
	fn answer(self, outcome: ReplaceOutcome) {
		let _ = self.ack.send(outcome);
	}
}

/// 世代番号付きの起動方法。ワーカーがどの起動方法で動いているかを見分ける。
#[derive(Debug)]
struct VersionedSpec {
	spec: WorkerSpec,
	generation: u64,
}

/// `rolling_restart` の失敗。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RollingRestartError {
	/// 新しい起動方法のワーカーが起動か ping に失敗した。全台を元の起動方法へ戻そうとした。
	///
	/// - `not_restored` が空なら全台が元の環境で動いている。新しい環境は消してよい
	///   (新しい環境のワーカーが裏で終わる途中のことがあるため、使用中なら間を置いてやり直す)
	/// - 空でなければ、その台が新しい環境のまま残った可能性がある。新しい環境を消してはならない
	#[error(
		"ワーカー {slot} を新しい環境で動かせません。元の環境へ戻せなかった台: {not_restored:?}"
	)]
	Failed {
		slot: usize,
		not_restored: Vec<usize>,
	},
	/// 全体の終了で中断した。
	#[error("終了中のため入れ替えを中断しました")]
	Stopped,
}

/// ワーカーへ要求を投げる窓口。`CachedResolver` はこの trait に依存する。
#[async_trait]
pub trait WorkerClient: Send + Sync {
	/// 要求を実行して `result` を返す。
	///
	/// # 引数
	/// - `request`: ワーカーへの要求
	/// - `priority`: 待ち行列の段
	///
	/// # 戻り値
	/// 成功応答の `result`
	///
	/// # エラー
	/// - ワーカーが失敗を返した: `ResolveError::Worker`
	/// - 応答が不正だった: `ResolveError::Worker` (`Internal`)。その台は再起動する
	/// - 再試行の後も上限を超えた: `ResolveError::Timeout`
	/// - 再試行の後もワーカーが死んだ: `ResolveError::WorkerDied`
	/// - 実行できるワーカーが無い、終了中: `ResolveError::Unavailable`
	/// - 回数制限で一時停止中 (YouTube へ問い合わせる要求だけ): `ResolveError::Paused`
	///
	/// # 例
	/// `let value = client.submit(WorkerRequest::Ping, Priority::Interactive).await?;`
	async fn submit(&self, request: WorkerRequest, priority: Priority) -> Reply;

	/// 要求がワーカーで実行中かの印を添えて実行する。印は要求をワーカーへ渡したときに立ち、
	/// 別の台へ回し直す (待ち行列へ戻す) ときに下りる。
	///
	/// - 既定の実装は印を使わずに `submit` へ委ねる (印は立たない)。`WorkerPool` が実装する
	///
	/// # 引数
	/// - `request`: ワーカーへの要求
	/// - `priority`: 待ち行列の段
	/// - `dispatched`: 実行中かの印
	///
	/// # 戻り値
	/// `submit` と同じ
	///
	/// # エラー
	/// `submit` と同じ
	///
	/// # 例
	/// `let value = client.submit_tracked(request, Priority::Prefetch, mark).await?;`
	async fn submit_tracked(
		&self,
		request: WorkerRequest,
		priority: Priority,
		dispatched: DispatchMark,
	) -> Reply {
		let _ = dispatched;
		self.submit(request, priority).await
	}

	/// 待機中のワーカーを温める。投げっぱなしで、待たない。
	///
	/// - 既定の実装は何もしない。`WorkerPool` が実装する
	///
	/// # 例
	/// `client.warm_idle();`
	fn warm_idle(&self) {}
}

/// ワーカーへ渡す 1 要求の持ち時間 (秒) を求める。
///
/// - `resolve_timeout_secs` から `REQUEST_BUDGET_MARGIN_SECS` を引く
/// - 設定の検証を経ない呼び出し (試験) で余裕より短い上限が来ても、1 秒は残す
///
/// # 引数
/// - `resolve_timeout_secs`: Rust 側が応答を待つ上限 (秒)
///
/// # 戻り値
/// 持ち時間 (秒)
///
/// # 例
/// `assert_eq!(request_budget_secs(30), 28);`
fn request_budget_secs(resolve_timeout_secs: u64) -> u64 {
	resolve_timeout_secs
		.saturating_sub(REQUEST_BUDGET_MARGIN_SECS)
		.max(1)
}

/// ワーカーのプール。
///
/// - 破棄すると `shutdown` と同じ終了を始める (完了は待たない)
pub struct WorkerPool {
	events: mpsc::UnboundedSender<Event>,
	current: Arc<ArcSwap<VersionedSpec>>,
	/// 次に使う起動方法の世代。
	next_generation: AtomicU64,
	worker_count: usize,
	/// 入れ替えを 1 本に絞る。await をまたいで持つが、他の処理はこのロックを取らず、
	/// 完了の通知は全体の終了でも必ず返るため止まらない。
	rolling: Mutex<()>,
	pause: Arc<PauseGate>,
	/// 1 つの要求の返事を待つ上限 (`worker.queue_wait_timeout_secs`)。
	queue_wait: Duration,
}

impl WorkerPool {
	/// ワーカーの起動を始める。完了は待たない。
	///
	/// - Tokio のランタイムの中で呼ぶこと
	/// - 起動できないワーカー、`startup_timeout_secs` 以内に ping に答えないワーカーは、
	///   バックオフしながら起動し直す
	/// - 起動方法の引数の後ろに `--request-budget-secs` を足す。`spec.args` には含めないこと
	///
	/// # 引数
	/// - `spec`: ワーカーの起動方法
	/// - `config`: `[worker]` の設定
	/// - `job`: 全ワーカーを入れる Job
	///
	/// # 戻り値
	/// プール
	///
	/// # 例
	/// `let pool = WorkerPool::start(spec, &config.worker, job);`
	pub fn start(spec: WorkerSpec, config: &WorkerConfig, job: Arc<Job>) -> Self {
		let (events, receiver) = mpsc::unbounded_channel();
		let (stop_sender, stop_receiver) = watch::channel(false);
		let current = Arc::new(ArcSwap::from_pointee(VersionedSpec {
			spec,
			generation: 0,
		}));
		let worker_count = config.worker_count as usize;
		// 0 は interval が受け付けない。設定の検証を経ない呼び出しでも落とさない
		let ping_interval = Duration::from_secs(config.ping_interval_secs.max(1));
		let ping_timeout = Duration::from_secs(
			config
				.ping_timeout_secs
				.clamp(1, config.resolve_timeout_secs.max(1)),
		);
		let startup_timeout = Duration::from_secs(config.startup_timeout_secs);
		let request_budget_secs = request_budget_secs(config.resolve_timeout_secs);
		let pause = Arc::new(PauseGate::new(config));

		let mut slots = Vec::with_capacity(worker_count);
		for index in 0..worker_count {
			let (commands, command_receiver) = mpsc::unbounded_channel();
			slots.push(SlotEntry {
				state: WorkerState::Starting,
				commands,
				pending_replace: None,
			});
			let slot = Slot {
				index,
				events: events.clone(),
				commands: command_receiver,
				stop_signal: stop_receiver.clone(),
				current: current.clone(),
				job: job.clone(),
				timeout: Duration::from_secs(config.resolve_timeout_secs),
				startup_timeout,
				request_budget_secs,
				ping_interval,
				ping_timeout,
				backoff: Backoff::new(),
				pending_replace: None,
				generation: None,
				pause: pause.clone(),
			};
			tokio::spawn(slot.run());
		}
		let manager = Manager {
			slots,
			interactive: VecDeque::new(),
			prefetch: VecDeque::new(),
			reserved: config.prefetch_reserved_workers as usize,
			interactive_limit: (config.interactive_queue_limit as usize).max(1),
			stopping: false,
			stop_signal: stop_sender,
			shutdown_waiters: Vec::new(),
			pause: pause.clone(),
			last_warm: None,
		};
		tokio::spawn(manager.run(receiver));
		Self {
			events,
			current,
			next_generation: AtomicU64::new(1),
			worker_count,
			rolling: Mutex::new(()),
			pause,
			queue_wait: Duration::from_secs(config.queue_wait_timeout_secs.max(1)),
		}
	}

	/// 回数制限で一時停止中なら、再開の時刻を返す。
	///
	/// # 戻り値
	/// 再開の時刻。停止していなければ `None`
	///
	/// # 例
	/// `if let Some(retry_at) = pool.paused_until() { tokio::time::sleep_until(retry_at).await; }`
	pub fn paused_until(&self) -> Option<Instant> {
		self.pause.paused_until()
	}

	/// ワーカーごとの状態を返す。
	///
	/// # 戻り値
	/// 番号の順の状態。プールが終わっていれば空
	///
	/// # 例
	/// `let states = pool.worker_states().await;`
	pub async fn worker_states(&self) -> Vec<WorkerState> {
		let (reply, receiver) = oneshot::channel();
		if self.events.send(Event::Inspect(reply)).is_err() {
			return Vec::new();
		}
		receiver.await.unwrap_or_default()
	}

	/// 回数制限で一時停止中か。
	///
	/// # 戻り値
	/// 停止中なら真
	///
	/// # 例
	/// `if pool.is_paused() { /* 更新を見送る */ }`
	pub fn is_paused(&self) -> bool {
		self.paused_until().is_some()
	}

	/// ワーカーを 1 台ずつ入れ替える。実行中の要求は失敗させない。
	///
	/// - 1 台ごとに入れ替え先のワーカーを起動して ping を確かめる。その間も古いワーカーで要求を受ける
	/// - 入れ替え先が ping に答えたら切り替え、次の台へ進む。古いワーカーは裏で標準入力を閉じて終わらせる
	///   (戻った時点で、まだ終わる途中のことがある)
	/// - 入れ替えの途中で死亡やタイムアウトにより再起動し、すでに新しい起動方法で動いている台は入れ替えない
	/// - 失敗すると残りの台を入れ替えず、起動方法を元に戻し、新しい起動方法で動いている台を
	///   同じ手順で元に戻す (新しい環境を消してよいかを呼び出し元が判断できるようにするため)。
	///   全台が元に戻れば `Failed { not_restored: [] }` を返し、新しい環境は消してよい
	/// - 成功した後は全台が新しい環境で動くため、古い環境を消してよい
	/// - どちらの環境も、裏で終わる途中のワーカーが少しの間使っていることがある。消せなければ間を置いてやり直すこと
	/// - 途中で future を破棄すると元へ戻らない。完了まで待つこと
	///
	/// # 引数
	/// - `spec`: 切り替え先の起動方法。`None` なら同じ環境で再起動する
	///
	/// # エラー
	/// - 起動か ping に失敗した: `RollingRestartError::Failed`
	/// - 終了中: `RollingRestartError::Stopped`
	///
	/// # 例
	/// `pool.rolling_restart(Some(new_spec)).await?;`
	pub async fn rolling_restart(
		&self,
		spec: Option<WorkerSpec>,
	) -> Result<(), RollingRestartError> {
		let _rolling = self.rolling.lock().await;
		let previous = self.current.load_full();
		let target = self.next_generation.fetch_add(1, Ordering::Relaxed);
		let next = VersionedSpec {
			spec: spec.unwrap_or_else(|| previous.spec.clone()),
			generation: target,
		};
		self.current.store(Arc::new(next));
		for slot in 0..self.worker_count {
			match self.replace_slot(slot, target).await {
				ReplaceOutcome::Done => {}
				ReplaceOutcome::Stopped => {
					self.current.store(previous);
					return Err(RollingRestartError::Stopped);
				}
				ReplaceOutcome::Failed => {
					tracing::error!(slot, "入れ替えに失敗したため元の環境へ戻します");
					let keep = previous.generation;
					self.current.store(previous);
					return Err(self.roll_back(slot, keep).await);
				}
			}
		}
		Ok(())
	}

	/// 元の世代で動いていない台を、元の起動方法へ入れ替える。
	///
	/// - 入れ替え済みの台に加え、入れ替え中に再起動して新しい起動方法になった台も戻す
	/// - 元の世代で動いている台は再起動しない
	///
	/// # 引数
	/// - `failed`: 失敗した台の番号
	/// - `keep`: 元の起動方法の世代
	///
	/// # 戻り値
	/// 呼び出し元へ返すエラー
	///
	/// # 例
	/// `return Err(self.roll_back(slot, previous.generation).await);`
	async fn roll_back(&self, failed: usize, keep: u64) -> RollingRestartError {
		let mut not_restored = Vec::new();
		for slot in 0..self.worker_count {
			match self.replace_slot(slot, keep).await {
				ReplaceOutcome::Done => {}
				ReplaceOutcome::Failed => not_restored.push(slot),
				ReplaceOutcome::Stopped => return RollingRestartError::Stopped,
			}
		}
		if !not_restored.is_empty() {
			tracing::error!(?not_restored, "元の環境へ戻せない台があります");
		}
		RollingRestartError::Failed {
			slot: failed,
			not_restored,
		}
	}

	/// 1 台の入れ替えを依頼して完了を待つ。
	///
	/// # 引数
	/// - `slot`: ワーカーの番号
	/// - `target`: 目的の世代。この世代で動いていれば入れ替えずに `Done` になる
	///
	/// # 戻り値
	/// 結果。管理タスクが終わっていれば `Stopped`
	///
	/// # 例
	/// `let outcome = self.replace_slot(0, target).await;`
	async fn replace_slot(&self, slot: usize, target: u64) -> ReplaceOutcome {
		let (ack, done) = oneshot::channel();
		let request = ReplaceRequest { ack, target };
		if self.events.send(Event::Replace { slot, request }).is_err() {
			return ReplaceOutcome::Stopped;
		}
		done.await.unwrap_or(ReplaceOutcome::Stopped)
	}

	/// 全体を終了する。全ワーカーのプロセスが回収されてから戻る。
	///
	/// - 待ち行列と実行中の要求は `Unavailable` で終わる
	/// - 待機中のワーカーは標準入力を閉じて終了を待ち、残れば強制終了する
	/// - 何度呼んでもよい。上限は `EXIT_GRACE` と強制終了の待ちの合計
	///
	/// # 例
	/// `pool.shutdown().await;`
	pub async fn shutdown(&self) {
		let (waiter, done) = oneshot::channel();
		if self.events.send(Event::Shutdown(Some(waiter))).is_ok() {
			// 管理タスクが先に終わると送信側ごと破棄されるが、その時点で終了済み
			let _ = done.await;
		}
	}
}

impl WorkerPool {
	/// 要求を管理タスクへ送り、返事を待つ。`submit` と `submit_tracked` の本体。
	///
	/// # 引数
	/// - `request`: ワーカーへの要求
	/// - `priority`: 待ち行列の段
	/// - `dispatched`: ワーカーで実行中かの印。None なら使わない
	///
	/// # 戻り値
	/// `WorkerClient::submit` と同じ
	///
	/// # エラー
	/// `WorkerClient::submit` と同じ
	///
	/// # 例
	/// `let value = self.submit_task(request, priority, None).await?;`
	async fn submit_task(
		&self,
		request: WorkerRequest,
		priority: Priority,
		dispatched: Option<DispatchMark>,
	) -> Reply {
		// 一時停止中は管理タスクへ送らない。ping と YouTube 以外の要求は止めない
		if let Some(retry_at) = paused_for(&self.pause, &request) {
			return Err(ResolveError::Paused { retry_at });
		}
		let (reply, answer) = oneshot::channel();
		let task = Task {
			request,
			priority,
			reply,
			retried: false,
			avoid: None,
			dispatched,
		};
		self.events
			.send(Event::Submit(task))
			.map_err(|_| ResolveError::Unavailable)?;
		// 送信側の破棄は、実行タスクの消失か全体の終了を意味する。
		// 上限を過ぎたら受け口を捨てる。待ち行列の要求は次の割り当てで外れ、実行中の要求の結果は捨てられる
		match tokio::time::timeout(self.queue_wait, answer).await {
			Ok(result) => result.unwrap_or(Err(ResolveError::Unavailable)),
			Err(_) => {
				tracing::warn!(
					wait_secs = self.queue_wait.as_secs(),
					"解決の返事を待つ上限を過ぎました"
				);
				Err(ResolveError::Timeout)
			}
		}
	}
}

#[async_trait]
impl WorkerClient for WorkerPool {
	async fn submit(&self, request: WorkerRequest, priority: Priority) -> Reply {
		self.submit_task(request, priority, None).await
	}

	async fn submit_tracked(
		&self,
		request: WorkerRequest,
		priority: Priority,
		dispatched: DispatchMark,
	) -> Reply {
		self.submit_task(request, priority, Some(dispatched)).await
	}

	/// 待機中のワーカーを 1 台温める。投げっぱなしで、待たない。
	///
	/// - 管理タスクが、空いている台が予約の数より多く、待っている要求が無く、一時停止中でなく、
	///   前に送ってから `WARM_MIN_INTERVAL` たっているときだけ 1 台へ送る (短い間に何度呼ばれても 1 回)
	/// - ワーカーは放置の後なら接続を張り直し、プレイヤーの URL を覚えていなければ取る (YouTube への要求は 2 回まで)
	///
	/// # 例
	/// `pool.warm_idle();`
	fn warm_idle(&self) {
		// 管理タスクが終わっていれば送れないが、終了中なので温める必要も無い
		let _ = self.events.send(Event::Warm);
	}
}

impl Drop for WorkerPool {
	/// 終了を始める。完了は待てないため、回収は実行タスクに任せる。
	fn drop(&mut self) {
		let _ = self.events.send(Event::Shutdown(None));
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn request_budget_leaves_the_margin() {
		assert_eq!(request_budget_secs(30), 30 - REQUEST_BUDGET_MARGIN_SECS);
		assert_eq!(request_budget_secs(1), 1);
	}
}

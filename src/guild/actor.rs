//! ギルドごとのアクター。
//! - 1 ギルドにつき 1 つの tokio タスク。ギルドの再生状態はここだけが持つ
//! - `tokio::select!` で、メールボックス、準備の遅延の通知のタイマー、待機の終了のタイマー、
//!   自動退出のタイマー、起動した処理の終了を待つ
//! - 接続、解決、`?p` の問い合わせは別タスクで実行し、結果をメッセージで受け取る
//! - 音声セッションの呼び出しは短いため、`voice.call_timeout_secs` で包んでその場で待つ。
//!   接続、移動、切断は、バックエンドの内側の上限と後始末の合計より長い上限 (`VoiceLimits`) で包む
//! - 通知は専用のタスクへ順に渡し、Discord への送信を待たない
//! - `playback_state` は曲の切替時に書き、再生位置は `persist.rs` が定期的に保存する
//! - 曲が変わるたびに世代 (`generation`) を増やし、古い解決結果を捨てる
//! - `?p` の受け付けと問い合わせは `lookup.rs`、接続と待ちと退出は `session.rs`、曲の進行は `track.rs`、
//!   先読みと先行の解決は `preload.rs` (いずれもこの下のモジュール) が処理する
//! - `?p` 以外の操作コマンドと自動退出は `commands.rs` (この下のモジュール) が処理する
//! - 管理画面からの操作と状態の読み取りは `operate.rs` (この下のモジュール) が処理する
//! - 解決と再生の失敗、音声接続の監視と回復は `supervise.rs` (この下のモジュール) が処理する
//! - 再生位置の保存、起動時の復元、終了は `persist.rs` (この下のモジュール) が処理する
//! - 起動した処理 (問い合わせ、接続、解決、先読み) の管理は `tasks.rs` (この下のモジュール) が行う
//! - 音声の呼び出しの上限時間での打ち切り、切断、参加の前の確認は `voice_call.rs` (隣のモジュール) にある
//! - 通知を順に送るタスクは `notices.rs` (隣のモジュール) にある
//! - 音声の呼び出しが時間切れになったら、そのセッションは壊れたとみなし、ループの先頭で回復を始める
//! - 呼び出し: 登録簿 (`registry.rs`) が `actor::spawn` で起動する

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::{AbortHandle, Id, JoinSet};
use tokio::time::Instant;

use super::message::{GuildMessage, LateResult};
use super::notices::{keys, plain, spawn_notice_task, with_args, QueuedNotice};
use super::notifier::Notice;
use super::prefetch::Prefetcher;
use super::registry::{ActorDeps, RegistryInner};
use super::state::{CurrentTrack, PlayerState, SessionChannels};
use super::store;
use super::voice_call::{with_timeout, VoiceCall};
use crate::audio::backend::{AudioError, AudioEvent, VoiceSession};
use crate::audio::limits::VoiceLimits;
use crate::config::DefaultsConfig;
use crate::db::playback::PlaybackState;
use crate::db::settings::{self, GuildSettings};
use crate::db::{Connection, DbError};
use crate::domain::{ChannelId, GuildId};
use supervise::Supervision;
use tasks::TaskKind;

// `?p` の受け付けと問い合わせ。アクターの非公開の状態を直接扱うため、別ファイルにした子のモジュールとして持つ
#[path = "lookup.rs"]
mod lookup;
// 再生のセッションの接続、待ち、退出。同じ理由で子のモジュールとして持つ
#[path = "session.rs"]
mod session;
// 曲の進行。同じ理由で子のモジュールとして持つ
#[path = "track.rs"]
mod track;
// 先読みと先行の解決。同じ理由で子のモジュールとして持つ
#[path = "preload.rs"]
mod preload;
// 操作コマンドの処理。アクターの非公開の状態を直接扱うため、別ファイルにした子のモジュールとして持つ
#[path = "commands.rs"]
mod commands;
// 管理画面からの操作と状態の読み取り。同じ理由で子のモジュールとして持つ
#[path = "operate.rs"]
pub(super) mod operate;
// 失敗時の手順と接続の回復。同じ理由で子のモジュールとして持つ
#[path = "supervise.rs"]
mod supervise;
// 再生位置の保存、起動時の復元、終了。同じ理由で子のモジュールとして持つ
#[path = "persist.rs"]
mod persist;
// 起動した処理の管理。同じ理由で子のモジュールとして持つ
#[path = "tasks.rs"]
mod tasks;

/// アクターを起動し、メールボックスの送信口を返す。
///
/// - メールボックスの容量は `limits.actor_mailbox`
/// - tokio のランタイムの中で呼ぶ
///
/// # 引数
/// - `guild`: 担当のギルド
/// - `id`: 登録簿が振る通し番号
/// - `deps`: 外部の部品
/// - `registry`: 終了時に登録を消すための登録簿
///
/// # 戻り値
/// メールボックスの送信口
///
/// # 呼び出し例
/// ```ignore
/// let tx = actor::spawn(guild, id, deps.clone(), Arc::downgrade(&inner));
/// ```
pub(crate) fn spawn(
	guild: GuildId,
	id: u64,
	deps: ActorDeps,
	registry: Weak<RegistryInner>,
) -> mpsc::Sender<GuildMessage> {
	let (tx, rx) = mpsc::channel(deps.config.limits.actor_mailbox.max(1));
	let notices = spawn_notice_task(deps.notifier.clone());
	let prefetch = Prefetcher::new(deps.config.playback.prefetch_tracks);
	let sup = Supervision::new(&deps.config);
	let actor = GuildActor {
		guild,
		id,
		deps,
		registry,
		tx: tx.clone(),
		rx,
		notices,
		state: PlayerState::Idle,
		voice: None,
		channels: None,
		session: 0,
		generation: 0,
		current: None,
		played_in_session: false,
		pending_lookups: 0,
		prefetch,
		settings: None,
		slow: None,
		idle: None,
		listeners: 0,
		alone: None,
		sup,
		save_at: None,
		pending_restore: None,
		tasks: JoinSet::new(),
		task_kinds: HashMap::new(),
		connect_cancel: Arc::new(AtomicBool::new(false)),
		startup: None,
		linger: None,
		preparing_in: None,
		first_audio_from: None,
		web_connect: false,
		last_result: None,
	};
	tokio::spawn(actor.run());
	tx
}

/// メッセージの処理の後に続けるか。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
	Continue,
	Stop,
}

/// 今の曲の処理の後に、呼び出し側が次の曲へ進むか。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
enum Next {
	/// 今の曲を飛ばした。呼び出し側は次の曲を始める
	Advance,
	/// 再生を始めた、解決や回復を待つ、または再生を止めた。呼び出し側は何もしない
	Stay,
}

/// 世代を進めるときの、`rate_limited` の解決のやり直しの待ち (`retry_at`) の扱い。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryWait {
	/// 待ちを捨てる (曲を差し替えた、曲を作り直す)
	Discard,
	/// 待ちの時刻を残し、新しい世代の待ちにする (同じ曲のまま再接続する回復)
	Carry,
}

/// 1 ギルドのアクター。
struct GuildActor {
	guild: GuildId,
	/// 登録簿が振った通し番号。
	id: u64,
	deps: ActorDeps,
	registry: Weak<RegistryInner>,
	/// 自分のメールボックスへの送信口。起動した処理と音声バックエンドへ渡す。
	tx: mpsc::Sender<GuildMessage>,
	rx: mpsc::Receiver<GuildMessage>,
	notices: mpsc::UnboundedSender<QueuedNotice>,
	state: PlayerState,
	voice: Option<Box<dyn VoiceSession>>,
	/// 再生のセッションの宛先。Idle 以外のときに持つ。
	channels: Option<SessionChannels>,
	/// セッションの番号。`?p` で Idle から接続を始めるたびに増やす。
	/// 古いセッションの接続、問い合わせ、先読みの結果を見分ける。
	session: u64,
	/// 曲の世代。今の曲が変わるたびに増やす。
	generation: u64,
	current: Option<CurrentTrack>,
	/// 今のセッションで、曲を今の曲にしたか。キューが空で退出するときに、再生の終了を通知するかを決める。
	/// - `set_current(Some(..))` で立て、`reset_to_idle` で下ろす
	played_in_session: bool,
	/// 今のセッションで結果を待っている `?p` の問い合わせの数。0 になるまでは、キューが空でも退出しない。
	pending_lookups: u32,
	prefetch: Prefetcher,
	/// ギルドの設定。セッションの間だけ持ち、退出で捨てる。
	settings: Option<GuildSettings>,
	/// 準備が遅いことを知らせる時刻。
	slow: Option<Instant>,
	/// 待機を終えてアクターを終了する時刻。Idle のときだけ持つ。
	idle: Option<Instant>,
	/// ボイスチャンネルの聴者 (Bot 以外) の人数。未受信の間は 0 (未暗号化を判定しない側に倒す)。
	listeners: u32,
	/// 聞き手が居ないため自動退出する時刻。聞き手が 0 人になってから、戻るまでの間だけ持つ。
	alone: Option<Instant>,
	/// 失敗と健全性の監視の状態 (健全性の確認の時刻、解決のやり直しの時刻、再接続の制限など)。
	sup: Supervision,
	/// 次に再生位置を定期的に保存する時刻。再生中 (Playing) の間だけ持つ。
	save_at: Option<Instant>,
	/// 復元の接続を待っている再生状態。復元で接続を始めてから、接続の完了までの間だけ持つ。
	pending_restore: Option<PlaybackState>,
	tasks: JoinSet<()>,
	/// 起動中の処理の種類と、個別に止めるためのハンドル
	task_kinds: HashMap<Id, (TaskKind, AbortHandle)>,
	/// 最後に起動した接続のタスクの取り消しの印。立てると、まだ参加を始めていない接続を始めない
	/// (接続のタスクは止めずに残すため、回復の切断の間に退出しても入り直さないようにする)
	connect_cancel: Arc<AtomicBool>,
	/// 再生の開始までの時間の記録。セッションを始めてから、最初の曲の再生を頼むまでの間だけ持つ。
	startup: Option<StartupTiming>,
	/// キューを流し終えた後に接続したまま待ち、退出する時刻 (`playback.linger_secs`)。待っている間だけ持つ。
	/// - 待つ間の状態は Preparing で、今の曲は無い。`?p` で待ちを終えて同じ接続のまま次の曲へ進む
	linger: Option<Instant>,
	/// 準備中のメッセージを出したまま、結果の通知で置き換えていないテキストチャンネル。
	/// 何も再生せずにキューが空になったとき、準備中のまま残さないために使う
	preparing_in: Option<ChannelId>,
	/// セッションを始めた時刻。最初の曲の再生を頼んでから、その曲の開始 (`TrackStarted`) を受けるまでの間だけ持つ
	/// (最初の音までの時間をログに出す計測)。
	first_audio_from: Option<Instant>,
	/// 今の接続が、管理画面からの参加か再参加によるものか。接続の結果が出るまでの間だけ立てる。
	/// 結果を `last_result` に残し、参加の失敗でキューを消さないために使う
	web_connect: bool,
	/// 管理画面から受け付けた、時間のかかる操作の最後の結果
	last_result: Option<LateResult>,
}

/// セッションを始めてから最初の曲の再生を頼むまでの時間の記録 (ログに出す計測)。
#[derive(Debug, Clone, Copy)]
struct StartupTiming {
	/// セッションを始めた時刻
	opened: Instant,
	/// 接続が終わるまでにかかった時間。接続の前は None
	connected: Option<Duration>,
}

impl GuildActor {
	/// アクターの本体。終了するまでメッセージとタイマーを待つ。
	///
	/// - Idle のまま `limits.actor_idle_timeout_secs` を過ぎると終了する。メッセージが届くたびに数え直す
	/// - 前の処理で音声の呼び出しが時間切れになっていたら、先に回復を始める
	/// - 再生中は `playback.position_save_interval_secs` ごとに再生位置を保存する
	/// - 終了時は登録簿から自分を消す
	///
	/// # 呼び出し例
	/// ```ignore
	/// tokio::spawn(actor.run());
	/// ```
	async fn run(mut self) {
		loop {
			self.recover_if_timed_out().await;
			self.refresh_idle(false);
			self.refresh_save_timer();
			let slow = self.slow;
			let save = self.save_at;
			let idle = self.idle;
			let alone = self.alone;
			let linger = self.linger;
			let health = self.sup.health_at;
			// 回復中は解決のやり直しを待たせる (時刻は残し、再接続の後に過ぎていればすぐやり直す)
			let retry = self
				.sup
				.retry_at
				.filter(|_| self.state != PlayerState::Recovering)
				.map(|(at, _)| at);
			tokio::select! {
				message = self.rx.recv() => {
					let Some(message) = message else {
						break;
					};
					// 画面を開いたままにしても、待機の終了を延ばさない
					let activity = !matches!(message, GuildMessage::Snapshot { .. });
					if self.handle(message).await == Flow::Stop {
						return;
					}
					self.refresh_idle(activity);
				}
				() = wait_deadline(slow) => self.on_slow(),
				() = wait_deadline(alone) => self.on_alone_timeout().await,
				() = wait_deadline(linger) => self.on_linger_timeout().await,
				() = wait_deadline(health) => self.on_health_due().await,
				() = wait_deadline(save) => self.on_save_due().await,
				() = wait_deadline(retry) => self.on_retry_due(),
				() = wait_deadline(idle) => {
					tracing::debug!(guild = self.guild.get(), "待機の時間を過ぎたためアクターを終了します");
					break;
				}
				Some(joined) = self.tasks.join_next_with_id() => self.on_task_joined(joined).await,
			}
		}
		self.retire();
	}

	/// メッセージを種類ごとの処理へ振り分ける。
	///
	/// - コマンドは `on_command` (`commands.rs`) へ渡す
	///
	/// # 引数
	/// - `message`: 届いたメッセージ
	///
	/// # 戻り値
	/// `Shutdown` なら `Flow::Stop`、それ以外は `Flow::Continue`
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.handle(message).await == Flow::Stop { return; }
	/// ```
	async fn handle(&mut self, message: GuildMessage) -> Flow {
		match message {
			GuildMessage::Command { command, context } => self.on_command(command, context).await,
			GuildMessage::VoiceMembersChanged { listeners } => {
				self.on_voice_members(listeners).await;
			}
			GuildMessage::QueryResolved {
				session,
				context,
				kind,
				result,
			} => {
				self.on_query_resolved(session, context, kind, result).await;
			}
			GuildMessage::Connected { session, result } => self.on_connected(session, result).await,
			GuildMessage::Resolved {
				generation,
				key,
				result,
			} => self.on_resolved(generation, key, result).await,
			GuildMessage::Prefetched {
				session,
				key,
				result,
			} => {
				self.on_prefetched(session, key, result).await;
			}
			GuildMessage::Audio(AudioEvent::TrackStarted { track }) => self.on_track_started(track),
			GuildMessage::Audio(AudioEvent::TrackEnded { track }) => {
				self.on_track_ended(track).await
			}
			GuildMessage::Audio(AudioEvent::TrackFailed { track, error }) => {
				self.on_track_failed(track, error).await;
			}
			GuildMessage::Audio(AudioEvent::Disconnected { reason }) => {
				self.on_disconnected(reason).await;
			}
			GuildMessage::Audio(AudioEvent::Reconnected) => {
				tracing::info!(guild = self.guild.get(), "音声の接続が自動で回復しました");
			}
			GuildMessage::Audio(AudioEvent::Moved { channel }) => self.on_moved(channel).await,
			GuildMessage::Snapshot { reply } => {
				// 画面が待つのをやめていれば捨てる
				let _ = reply.send(self.snapshot());
			}
			GuildMessage::Operate { operation, reply } => self.on_operate(operation, reply).await,
			GuildMessage::SettingsChanged => self.on_settings_changed().await,
			GuildMessage::Restore(request) => self.on_restore(request).await,
			GuildMessage::Shutdown { done } => {
				self.on_shutdown(done).await;
				return Flow::Stop;
			}
		}
		Flow::Continue
	}

	/// 準備が `playback.slow_notice_secs` を超えたことを通知する。1 回の準備につき 1 回。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_slow();
	/// ```
	fn on_slow(&mut self) {
		self.slow = None;
		let waiting = matches!(self.state, PlayerState::Connecting | PlayerState::Preparing);
		if let (true, Some(channels)) = (waiting, self.channels) {
			self.notify(channels.text, plain(keys::SLOW));
		}
	}

	/// 登録簿から自分を消し、メールボックスを閉じる。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.retire();
	/// ```
	fn retire(&mut self) {
		match self.registry.upgrade() {
			Some(registry) => registry.retire(self.guild, self.id, &mut self.rx),
			None => self.rx.close(),
		}
	}

	/// 待機の終了の時刻を更新する。
	///
	/// - Idle でなければ消す。Idle で、メッセージを処理した後か未設定なら、今から数え直す
	///
	/// # 引数
	/// - `activity`: メッセージを処理した直後なら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.refresh_idle(true);
	/// ```
	fn refresh_idle(&mut self, activity: bool) {
		if self.state != PlayerState::Idle {
			self.idle = None;
		} else if activity || self.idle.is_none() {
			let timeout = Duration::from_secs(self.deps.config.limits.actor_idle_timeout_secs);
			self.idle = Some(Instant::now() + timeout);
		}
	}

	/// ギルドの設定を返す。セッションの間は読み込んだものを使い回す。
	///
	/// - 読めなければ警告して既定値を返す (保持せず、次の呼び出しで読み直す)
	///
	/// # 戻り値
	/// 既定値を解決した設定
	///
	/// # 呼び出し例
	/// ```ignore
	/// let volume = self.settings().await.volume;
	/// ```
	async fn settings(&mut self) -> GuildSettings {
		if let Some(settings) = &self.settings {
			return settings.clone();
		}
		let guild = self.guild;
		let defaults = self.deps.config.defaults.clone();
		let limits = self.deps.config.limits.clone();
		match self
			.deps
			.db
			.reader
			.read(move |c| settings::load_bounded(c, guild, &defaults, &limits))
			.await
		{
			Ok(loaded) => {
				self.settings = Some(loaded.clone());
				loaded
			}
			Err(error) => {
				tracing::warn!(guild = guild.get(), %error, "ギルドの設定を読めません。既定値を使います");
				default_settings(&self.deps.config.defaults)
			}
		}
	}

	/// 書き込みスレッドで処理を実行する。失敗したら 1 回だけやり直す (`store::write_with_retry`)。
	///
	/// # 引数
	/// - `f`: 接続を受け取る処理。やり直しのため Fn を求める (取り込んだ値は複製しない)
	///
	/// # 戻り値
	/// `f` の戻り値
	///
	/// # エラー
	/// 2 回とも失敗したときの 2 回目のエラー
	///
	/// # 呼び出し例
	/// ```ignore
	/// let item = self.write(move |c| store::pop_next(c, guild, channels)).await?;
	/// ```
	fn write<T, F>(&self, f: F) -> impl Future<Output = Result<T, DbError>> + Send + 'static
	where
		T: Send + 'static,
		F: Fn(&Connection) -> Result<T, DbError> + Send + Sync + 'static,
	{
		// アクターを借りたまま待たない (切断などと並行して待てるように、書き込みの口を複製して渡す)
		let writer = self.deps.db.writer.clone();
		let guild = self.guild;
		async move { store::write_with_retry(&writer, guild, f).await }
	}

	/// 通知を通知のタスクへ渡す。待たない。
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.notify(channel, plain(keys::SLOW));
	/// ```
	fn notify(&mut self, channel: ChannelId, notice: Notice) {
		self.send_notice(channel, notice, false);
	}

	/// セッションの準備の結果 (再生の開始、準備の失敗、セッションの終わり) を通知のタスクへ渡す。待たない。
	///
	/// - 同じチャンネルに準備中のメッセージがあれば、それを編集してこの通知に置き換える
	///   (`notify` の通知は置き換えない。別の人のコマンドへの応答で準備中のメッセージを書き換えないため)
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.notify_outcome(channels.text, notice);
	/// ```
	pub(super) fn notify_outcome(&mut self, channel: ChannelId, notice: Notice) {
		self.send_notice(channel, notice, true);
	}

	/// 接頭辞を差し込んだ案内を作る。保存 (`saved`) に失敗していれば代わりに `error.save_failed`。
	///
	/// - 再生を止めてキューを残すとき、回復や復元に失敗したときの案内 (`?p` での再開を勧める) に使う
	///
	/// # 引数
	/// - `key`: 案内のキー (`{prefix}` を含む)
	/// - `saved`: キューと再生状態の書き込みの結果
	///
	/// # 戻り値
	/// 送る通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// let notice = self.resume_notice(keys::REJOIN_FAILED, &saved);
	/// ```
	pub(super) fn resume_notice<T, E>(&self, key: &'static str, saved: &Result<T, E>) -> Notice {
		match saved {
			Ok(_) => with_args(
				key,
				[(keys::ARG_PREFIX, self.deps.config.bot.prefix.clone())],
			),
			Err(_) => plain(keys::SAVE_FAILED),
		}
	}

	/// 通知を通知のタスクへ渡す。`notify` と `notify_outcome` の本体。
	///
	/// - 準備中のメッセージを出した、または置き換えたことを `preparing_in` に記録する
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	/// - `replaces_preparing`: 同じチャンネルの準備中のメッセージを置き換えるか
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.send_notice(channel, notice, false);
	/// ```
	fn send_notice(&mut self, channel: ChannelId, notice: Notice, replaces_preparing: bool) {
		if matches!(notice.key, keys::PREPARING | keys::SLOW) {
			self.preparing_in = Some(channel);
		} else if replaces_preparing && self.preparing_in == Some(channel) {
			self.preparing_in = None;
		}
		let queued = QueuedNotice {
			channel,
			notice,
			replaces_preparing,
		};
		if self.notices.send(queued).is_err() {
			tracing::warn!(
				guild = self.guild.get(),
				"通知のタスクが終了しているため通知を捨てます"
			);
		}
	}

	/// 音声セッションを呼び出す。`voice.call_timeout_secs` で打ち切る。
	///
	/// - 未接続なら呼ばずに `NotConnected`
	/// - 時間切れならセッションが壊れたとみなして記録する。ループの先頭で回復を始める。
	///   回復を始めるまでの呼び出しは、待たずに `Timeout` を返す
	/// - 成功したら、応答の無いセッションとしての記録 (`Supervision::broken`) を消す
	///
	/// # 引数
	/// - `call`: セッションを受け取り、呼び出しの future を返す処理
	///
	/// # 戻り値
	/// 呼び出しの結果
	///
	/// # エラー
	/// 呼び出しのエラー、`NotConnected`、`Timeout`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let track = self.call_voice(move |voice| voice.play(request)).await?;
	/// ```
	async fn call_voice<T>(
		&mut self,
		call: impl for<'a> FnOnce(&'a mut dyn VoiceSession) -> VoiceCall<'a, T>,
	) -> Result<T, AudioError> {
		let limit = self.call_timeout();
		self.call_voice_within(limit, call).await
	}

	/// 音声セッションを、`limit` で打ち切って呼び出す。それ以外は `call_voice` と同じ。
	///
	/// - バックエンドの内側の上限が `voice.call_timeout_secs` より長い呼び出し (`move_to`、`play`、`preload`) に使う
	///
	/// # 引数
	/// - `limit`: 上限時間
	/// - `call`: セッションを受け取り、呼び出しの future を返す処理
	///
	/// # 戻り値
	/// 呼び出しの結果
	///
	/// # エラー
	/// 呼び出しのエラー、`NotConnected`、`Timeout`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let limit = self.voice_limits().move_to();
	/// self.call_voice_within(limit, |voice| voice.move_to(target)).await?;
	/// ```
	async fn call_voice_within<T>(
		&mut self,
		limit: Duration,
		call: impl for<'a> FnOnce(&'a mut dyn VoiceSession) -> VoiceCall<'a, T>,
	) -> Result<T, AudioError> {
		if self.sup.timed_out {
			return Err(AudioError::Timeout);
		}
		let Some(voice) = self.voice.as_deref_mut() else {
			return Err(AudioError::NotConnected);
		};
		let result = with_timeout(limit, call(voice)).await;
		match &result {
			Ok(_) => self.sup.broken = false,
			Err(AudioError::Timeout) => {
				tracing::warn!(
					guild = self.guild.get(),
					"音声の呼び出しが時間切れになりました。切断として扱います"
				);
				self.sup.timed_out = true;
			}
			Err(_) => {}
		}
		result
	}

	/// 音声セッションの呼び出しの上限時間 (`voice.call_timeout_secs`)。
	///
	/// # 戻り値
	/// 上限時間
	///
	/// # 呼び出し例
	/// ```ignore
	/// with_timeout(self.call_timeout(), voice.pause()).await?;
	/// ```
	fn call_timeout(&self) -> Duration {
		self.voice_limits().call()
	}

	/// 音声の呼び出しの上限時間の組 (`[voice]` から導く)。
	///
	/// # 戻り値
	/// 上限時間の組
	///
	/// # 呼び出し例
	/// ```ignore
	/// let limit = self.voice_limits().connect();
	/// ```
	fn voice_limits(&self) -> VoiceLimits {
		VoiceLimits::new(&self.deps.config.voice)
	}

	/// 準備が遅いと知らせるまでの時間 (`playback.slow_notice_secs`)。
	///
	/// # 戻り値
	/// しきい値
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.slow = Some(Instant::now() + self.slow_threshold());
	/// ```
	fn slow_threshold(&self) -> Duration {
		Duration::from_secs(self.deps.config.playback.slow_notice_secs)
	}
}

/// 時刻まで待つ。None なら永遠に待つ (`select!` の枝を止めるため)。
///
/// # 引数
/// - `deadline`: 待つ時刻
///
/// # 呼び出し例
/// ```ignore
/// tokio::select! { () = wait_deadline(self.slow) => ..., }
/// ```
async fn wait_deadline(deadline: Option<Instant>) {
	match deadline {
		Some(at) => tokio::time::sleep_until(at).await,
		None => std::future::pending().await,
	}
}

/// 設定を読めないときの既定値。ループは無効。
///
/// # 引数
/// - `defaults`: `[defaults]` の設定
///
/// # 戻り値
/// 既定値の設定
///
/// # 呼び出し例
/// ```ignore
/// let settings = default_settings(&config.defaults);
/// ```
fn default_settings(defaults: &DefaultsConfig) -> GuildSettings {
	GuildSettings {
		volume: defaults.volume,
		queue_limit: defaults.queue_limit,
		playlist_limit: defaults.playlist_limit,
		alone_timeout_secs: defaults.alone_timeout_secs,
		loop_enabled: false,
	}
}

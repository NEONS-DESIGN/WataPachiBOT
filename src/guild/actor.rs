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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::{AbortHandle, Id, JoinSet};
use tokio::time::Instant;

use super::message::{
	CommandContext, GuildMessage, LateResult, LookupKind, QueryResult, VoiceLink,
};
use super::notices::{
	counted, denial_notice, keys, lookup_failure_key, plain, spawn_notice_task, titled,
	titled_code, with_args, QueuedNotice,
};
use super::notifier::{Card, Notice, PlaylistCard, TrackCard};
use super::prefetch::{Prefetcher, StartedStream};
use super::query::{self, Query};
use super::registry::{ActorDeps, RegistryInner};
use super::state::{CurrentTrack, PlayerState, SessionChannels};
use super::store::{self, item_from_meta, item_from_stream};
use super::voice_call::{check_access, disconnect_within, with_timeout, AccessPurpose, VoiceCall};
use crate::audio::backend::{AudioError, AudioEvent, PlayRequest, TrackId, VoiceSession};
use crate::audio::limits::VoiceLimits;
use crate::config::DefaultsConfig;
use crate::db::playback::{self, PlaybackState};
use crate::db::queue::{self, NewQueueItem};
use crate::db::settings::{self, GuildSettings};
use crate::db::{cache, now_secs, Connection, DbError};
use crate::domain::{
	AttachmentRef, ChannelId, GuildId, Priority, ResolveError, ResolveErrorCode, ResolvedStream,
	TrackKey, TrackKind,
};
use crate::gateway::attachments::HistoryAccess;
use crate::ui::embed::track_url;
use supervise::Supervision;
use tasks::TaskKind;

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

/// 終えた曲の記録 (履歴、ループのときのキューの末尾への追加) に要る値。
struct FinishedRecord {
	/// 終えた曲
	item: NewQueueItem,
	/// 再生を始めた UNIX 秒。再生を始めていなければ None (履歴に記録しない)
	played_at: Option<i64>,
	/// ループ中ならキューの上限。ループしていなければ None
	loop_limit: Option<u32>,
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

	/// `?p` を受ける。
	///
	/// - 実行者がボイスチャンネルに居なければ、エラーを通知して終える
	/// - 対応外の URL、空の検索語 (`<>` だけなど) は、問い合わせず、接続も始めずにエラーを通知する
	/// - Idle なら準備中を通知して接続を始める。問い合わせ (解決、検索、一覧) は常に別タスクで行う
	///
	/// # 引数
	/// - `text`: `?p` の引数
	/// - `context`: コマンドの発行元
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_play(&query, context).await;
	/// ```
	async fn on_play(&mut self, text: &str, context: CommandContext) {
		let Some(voice) = self.invoker_voice(&context) else {
			return;
		};
		let query = query::classify(text);
		let rejected = match query {
			Query::Unsupported => Some(keys::UNSUPPORTED_URL),
			Query::SoundCloudUnsupported => Some(keys::SOUNDCLOUD_UNSUPPORTED_URL),
			Query::NiconicoUnsupported => Some(keys::NICONICO_UNSUPPORTED_URL),
			Query::Empty => Some(keys::LOOKUP_SEARCH_EMPTY),
			Query::Track(_)
			| Query::Playlist(_)
			| Query::Search(_)
			| Query::SoundCloudShortLink(_) => None,
		};
		if let Some(key) = rejected {
			self.notify(context.text_channel, plain(key));
			return;
		}
		self.begin_session_if_needed(voice, context.text_channel)
			.await;
		// 問い合わせを先に始め、通知先の書き込みを待つ間も解決を進める (結果の通知先は context が持つ)
		let text = context.text_channel;
		self.spawn_lookup(query, context).await;
		self.follow_text_channel(text).await;
	}

	/// `?p` の実行者が入っているボイスチャンネルを返す。入っていなければ `error.not_in_voice` を通知する。
	///
	/// # 引数
	/// - `context`: コマンドの発行元
	///
	/// # 戻り値
	/// 実行者のボイスチャンネル。入っていなければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// let Some(voice) = self.invoker_voice(&context) else { return; };
	/// ```
	fn invoker_voice(&mut self, context: &CommandContext) -> Option<ChannelId> {
		if context.voice_channel.is_none() {
			self.notify(context.text_channel, plain(keys::NOT_IN_VOICE));
		}
		context.voice_channel
	}

	/// Idle なら、準備中を通知して再生のセッションを始める (`begin_session`)。
	///
	/// - キューを流し終えて待っている (`linger`) なら、待ちを終える。実行者が同じボイスチャンネルに居れば
	///   接続をそのまま使い (`resume_from_linger`)、別のチャンネルなら知らせずに新しいセッションを始める
	///   (前の接続の切断は、新しい接続のタスクが先に行う)
	/// - それ以外 (接続中・準備中・再生中など) は何もしない
	///
	/// # 引数
	/// - `voice`: 実行者のボイスチャンネル
	/// - `text`: 通知先のテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.begin_session_if_needed(voice, context.text_channel).await;
	/// ```
	async fn begin_session_if_needed(&mut self, voice: ChannelId, text: ChannelId) {
		if self.linger.is_some() {
			if self
				.channels
				.is_some_and(|channels| channels.voice == voice)
			{
				self.resume_from_linger(text);
				return;
			}
			tracing::info!(
				guild = self.guild.get(),
				"待ちの間に別のボイスチャンネルから ?p されたため、退出して入り直します"
			);
			// 切断は接続のタスクが先に行う (問い合わせを切断の分だけ遅らせないため)
			let previous = self.voice.take();
			self.reset_to_idle();
			self.begin_session(SessionChannels { voice, text }, previous);
			return;
		}
		if self.state == PlayerState::Idle {
			self.begin_session(SessionChannels { voice, text }, None);
		}
	}

	/// キューを流し終えた後の待ちを終え、同じ接続のまま新しい曲の準備に戻る。
	///
	/// - 準備中を通知し、通知先を `text` にする (`playback_state` は次の曲の取り出しで書く)
	/// - セッションで曲を今の曲にしたかの印を下ろす (この後の問い合わせが失敗しても再生の終了を重ねて知らせないため)
	/// - 開始までの時間の記録を始め直す (接続の時間は 0 として記録する)
	///
	/// # 引数
	/// - `text`: `?p` を受けたテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.resume_from_linger(context.text_channel);
	/// ```
	fn resume_from_linger(&mut self, text: ChannelId) {
		self.linger = None;
		self.notify(text, plain(keys::PREPARING));
		if let Some(channels) = self.channels.as_mut() {
			channels.text = text;
		}
		self.played_in_session = false;
		let now = Instant::now();
		self.slow = Some(now + self.slow_threshold());
		self.startup = Some(StartupTiming {
			opened: now,
			connected: Some(Duration::ZERO),
		});
	}

	/// キューを流し終えた後の待ちの時刻になった。知らせずに退出する (キューは空)。
	///
	/// # 呼び出し例
	/// ```ignore
	/// () = wait_deadline(linger) => self.on_linger_timeout().await,
	/// ```
	async fn on_linger_timeout(&mut self) {
		self.linger = None;
		tracing::debug!(guild = self.guild.get(), "待ちの時間を過ぎたため退出します");
		self.leave().await;
	}

	/// キューを流し終えた後の待ちの最中なら、知らせずに退出する。
	///
	/// - 聞き手が居なくなったとき、接続が切れたときに使う (待ちは次の `?p` のためなので、続ける意味が無い)
	///
	/// # 戻り値
	/// 待ちの最中で退出したら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.leave_if_lingering().await { return; }
	/// ```
	pub(super) async fn leave_if_lingering(&mut self) -> bool {
		if self.linger.is_none() {
			return false;
		}
		self.on_linger_timeout().await;
		true
	}

	/// `?p` を受けたテキストチャンネルを、セッションの通知先にする (自動退出などを最後の `?p` の場所へ知らせる)。
	///
	/// - 再生中・一時停止中・回復中のときだけ替える。接続中と準備中は替えない
	///   (準備中のメッセージは準備の結果の通知が同じチャンネルで置き換えるため、替えると前のチャンネルに残る)
	/// - 通知先が同じなら何もしない
	/// - `playback_state` の通知先も書き換える (今のセッションの行の見分けと、再起動の後の復元の通知に使うため)。
	///   書けなければログに残す
	///
	/// # 引数
	/// - `text`: `?p` を受けたテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.follow_text_channel(context.text_channel).await;
	/// ```
	async fn follow_text_channel(&mut self, text: ChannelId) {
		if !matches!(
			self.state,
			PlayerState::Playing | PlayerState::Paused | PlayerState::Recovering
		) {
			return;
		}
		let Some(channels) = self.channels.as_mut() else {
			return;
		};
		if channels.text == text {
			return;
		}
		channels.text = text;
		let guild = self.guild;
		if let Err(error) = self
			.write(move |c| playback::set_text_channel(c, guild, text))
			.await
		{
			tracing::error!(guild = guild.get(), %error, "通知先を再生状態に保存できません");
		}
	}

	/// 引数なしの `?p` の音声の添付を受ける。
	///
	/// - 実行者がボイスチャンネルに居なければ、エラーを通知して終える
	/// - `direct.enabled` が false なら `error.direct_disabled` を通知し、接続もキューも DB も変えない
	/// - Idle なら準備中を通知して接続を始める
	/// - 各添付の解決結果を解決のキャッシュ (`resolve_cache`、`track_meta`) に書き、書き込みを待つ。
	///   書けなければ `error.lookup_failed` を通知し、何もキューへ入れない
	/// - 書けたら `?p` の問い合わせの結果と同じ道筋でキューへ入れ、次の曲か先読みを始める。ワーカーは使わない
	/// - 1 曲以上入れたら、添付のチャンネルを Bot が読み直せるかを別タスクで確かめる (`spawn_history_check`)
	///
	/// # 引数
	/// - `attachments`: そのメッセージの音声の添付 (添付の順)
	/// - `context`: コマンドの発行元
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_play_attachments(attachments, context).await;
	/// ```
	async fn on_play_attachments(
		&mut self,
		attachments: Vec<AttachmentRef>,
		context: CommandContext,
	) {
		let Some(voice) = self.invoker_voice(&context) else {
			return;
		};
		if !self.deps.config.direct.enabled {
			self.notify(context.text_channel, plain(keys::DIRECT_DISABLED));
			return;
		}
		// 解析器は空の一覧を作らないが、念のため接続を始める前に断る
		let Some(source_channel) = attachments.first().map(|attachment| attachment.channel) else {
			self.notify(context.text_channel, plain(keys::LOOKUP_FAILED));
			return;
		};
		self.begin_session_if_needed(voice, context.text_channel)
			.await;
		self.follow_text_channel(context.text_channel).await;
		let streams: Vec<ResolvedStream> =
			attachments.iter().map(AttachmentRef::to_stream).collect();
		let rows = streams.clone();
		let written = self
			.write(move |c| {
				for stream in &rows {
					cache::put_stream(c, stream)?;
				}
				Ok(())
			})
			.await;
		let added = match written {
			Ok(()) => {
				self.enqueue_found(QueryResult::Attachments(streams), &context)
					.await
			}
			Err(error) => {
				tracing::error!(guild = self.guild.get(), %error, "添付の解決結果を書けません");
				self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
				0
			}
		};
		self.continue_after_lookup().await;
		if added > 0 {
			self.spawn_history_check(source_channel, context.text_channel);
		}
	}

	/// 添付のチャンネルを Bot が読み直せるかを別タスクで確かめ、権限が無いと確かめたら `play.attachment_no_history` を送る。
	///
	/// - 読み直せないと、URL の期限 (約 24 時間) の後に添付の曲を取り直せない旨を知らせる
	/// - 確かめるのは `direct.discord_fetch_timeout_secs` まで
	/// - 確かめられない (`Unknown`、時間切れ) ときは知らせない。権限が無いと決めつけて誤った案内をしないため
	/// - 通知は通知のタスクへ直接渡す。この関数より前に渡した追加の知らせの後に届く
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	/// - `reply`: 通知先のテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_history_check(attachment.channel, context.text_channel);
	/// ```
	fn spawn_history_check(&self, channel: ChannelId, reply: ChannelId) {
		let source = Arc::clone(&self.deps.attachments);
		let notices = self.notices.clone();
		let guild = self.guild;
		let limit = Duration::from_secs(self.deps.config.direct.discord_fetch_timeout_secs);
		tokio::spawn(async move {
			let access = tokio::time::timeout(limit, source.history_access(channel))
				.await
				.unwrap_or(HistoryAccess::Unknown);
			match access {
				HistoryAccess::Denied => {}
				HistoryAccess::Allowed => return,
				HistoryAccess::Unknown => {
					tracing::debug!(
						guild = guild.get(),
						channel = channel.get(),
						"履歴の権限を確かめられないため、権限の知らせを出しません"
					);
					return;
				}
			}
			let queued = QueuedNotice {
				channel: reply,
				notice: plain(keys::ATTACHMENT_NO_HISTORY),
				replaces_preparing: false,
			};
			if notices.send(queued).is_err() {
				tracing::debug!(
					guild = guild.get(),
					"通知のタスクが終了しているため、権限の知らせを捨てます"
				);
			}
		});
	}

	/// 再生のセッションを始める。準備中を通知し、接続を別タスクで始める。
	///
	/// - セッションの番号を 1 つ進める。以後、前のセッションで起動した処理の結果は捨てる
	/// - 接続は `VoiceLimits::connect` で打ち切る。結果は `Connected` で届く
	///
	/// # 引数
	/// - `channels`: 接続するボイスチャンネルと、通知先のテキストチャンネル
	/// - `previous`: 接続の前に切断するセッション。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.begin_session(SessionChannels { voice, text }, None);
	/// ```
	fn begin_session(
		&mut self,
		channels: SessionChannels,
		previous: Option<Box<dyn VoiceSession>>,
	) {
		self.notify(channels.text, plain(keys::PREPARING));
		self.open_session(channels, previous);
	}

	/// セッションを始め、接続を別タスクで始める。通知はしない (`?p` と復元の共通の部分)。
	///
	/// - Connecting にし、セッションの番号を 1 つ進め、準備の遅延の通知の時刻を決める
	///
	/// # 引数
	/// - `channels`: 接続するボイスチャンネルと、通知先のテキストチャンネル
	/// - `previous`: 接続の前に切断するセッション。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.open_session(SessionChannels { voice, text }, None);
	/// ```
	fn open_session(&mut self, channels: SessionChannels, previous: Option<Box<dyn VoiceSession>>) {
		self.state = PlayerState::Connecting;
		self.channels = Some(channels);
		// Idle の間のコマンド (?loop、?vol) で読んだ設定を持ち越さず、セッションの始めに読み直す
		self.settings = None;
		let now = Instant::now();
		self.slow = Some(now + self.slow_threshold());
		self.startup = Some(StartupTiming {
			opened: now,
			connected: None,
		});
		self.session += 1;
		self.spawn_connect(channels.voice, previous);
	}

	/// ボイスチャンネルへの接続を別タスクで始める。結果は今のセッションの番号を添えた `Connected` で届く。
	///
	/// - 接続は `VoiceLimits::connect` で打ち切る (バックエンドの参加の時間切れと Call の削除が先に終わる長さ)
	/// - `previous` があれば、同じタスクの中で先に切断してから接続する (切断と接続の順を保ち、アクターは待たない)。
	///   切断は `VoiceLimits::disconnect` で打ち切り、失敗はログに残すだけ
	/// - 参加を始める前に取り消しの印 (`connect_cancel`) が立っていたら接続せず、
	///   `AudioError::NotConnected` を返す (`on_connected` が古い結果として捨てる)
	/// - 権限と満員の確認 (`check_access`。REST を待つことがある) と参加を同時に始める (確認の REST の分だけ
	///   参加を遅らせないため)。確認が断ったら `AudioError::Denied` を返し、参加の結果は使わずに切断する
	///   (参加が先に終わっていればその場で、まだなら終わるのを別タスクで待って)。
	///   参加が先に終わっても確認の結果を待つ (話す権限が無いのに入ったままにしないため)
	/// - 確認の最中の `?leave` では参加は止めない。届いた接続は `on_connected` が古いものとして切断する
	/// - セッションの始めと、回復の再接続で使う (回復ではセッションの番号を変えない)
	///
	/// # 引数
	/// - `channel`: 接続するボイスチャンネル
	/// - `previous`: 接続の前に切断するセッション (回復の再接続、待ちの間の別のチャンネルからの `?p`)。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_connect(channels.voice, None);
	/// ```
	fn spawn_connect(&mut self, channel: ChannelId, previous: Option<Box<dyn VoiceSession>>) {
		let session = self.session;
		let audio = self.deps.audio.clone();
		let access = self.deps.access.clone();
		let guild = self.guild;
		let events = self.tx.clone();
		let limit = self.voice_limits().connect();
		let access_limit = self.voice_limits().access();
		let disconnect_limit = self.voice_limits().disconnect();
		let cancel = Arc::new(AtomicBool::new(false));
		self.connect_cancel = Arc::clone(&cancel);
		self.spawn_task(TaskKind::Connect(session), async move {
			let cancelled = || GuildMessage::Connected {
				session,
				result: Err(AudioError::NotConnected),
			};
			if let Some(previous) = previous {
				disconnect_within(guild, disconnect_limit, previous).await;
			}
			if cancel.load(Ordering::Acquire) {
				return cancelled();
			}
			// 参加は別タスクへ渡すことがあるため、Box に入れて持つ
			let mut joining: VoiceCall<'static, Box<dyn VoiceSession>> = Box::pin(async move {
				with_timeout(limit, audio.connect(guild, channel, events)).await
			});
			let checking = check_access(
				access.as_ref(),
				access_limit,
				guild,
				channel,
				AccessPurpose::Join,
			);
			tokio::pin!(checking);
			let (denial, joined) = tokio::select! {
				denial = &mut checking => (denial, None),
				joined = &mut joining => (checking.await, Some(joined)),
			};
			let result = match (denial, joined) {
				(Some(denial), joined) => {
					abandon_join(guild, disconnect_limit, joined, joining);
					Err(AudioError::Denied(denial))
				}
				(None, Some(joined)) => joined,
				(None, None) => joining.await,
			};
			GuildMessage::Connected {
				session,
				result: result.map(VoiceLink),
			}
		});
	}

	/// 結果が今のセッションのものか。
	///
	/// - 番号が違う、または Idle (同じ番号のセッションが終わった後) なら古い
	///
	/// # 引数
	/// - `session`: 結果を起動したときのセッションの番号
	///
	/// # 戻り値
	/// 今のセッションの結果なら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !self.is_current_session(session) { return; }
	/// ```
	fn is_current_session(&self, session: u64) -> bool {
		session == self.session && self.state != PlayerState::Idle
	}

	/// `?p` の問い合わせを別タスクで始める。結果は `QueryResolved` で届く。
	///
	/// - 動画は解決 (`Priority::Interactive`)、検索語は検索、プレイリストは一覧の取得
	///   (上限はギルドの `playlist_limit`)
	/// - SoundCloud の短縮リンクは、まず行き先を問い合わせ (`expand_short_link`)、曲なら解決、プレイリストなら
	///   一覧の取得へ進む。結果の種類 (`LookupKind`) は行き先のもの。行き先を得られなければ動画の失敗として知らせる
	///
	/// # 引数
	/// - `query`: 分類済みの引数 (`Unsupported` と `Empty` 以外)
	/// - `context`: コマンドの発行元。結果に添えて返す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_lookup(query, context).await;
	/// ```
	async fn spawn_lookup(&mut self, query: Query, context: CommandContext) {
		// 設定の読み込み (DB) はプレイリストになりうるときだけ待つ。動画と検索の問い合わせを遅らせない。
		// 短縮リンクは行き先を問い合わせるまでプレイリストか分からないため、先に読んでおく
		let playlist_limit = match query {
			Query::Playlist(_) | Query::SoundCloudShortLink(_) => {
				self.settings().await.playlist_limit
			}
			_ => 0,
		};
		let resolver = self.deps.resolver.clone();
		let task_context = context.clone();
		let session = self.session;
		self.pending_lookups += 1;
		// 処理が異常終了したときの失敗の種類。短縮リンクは行き先が分からないため動画として扱う
		let task_kind = TaskKind::Lookup {
			session,
			context,
			kind: lookup_kind(&query),
		};
		self.spawn_task(task_kind, async move {
			let query = match query {
				Query::SoundCloudShortLink(url) => match resolver.expand_short_link(&url).await {
					Ok(expanded) => expanded,
					Err(error) => {
						return GuildMessage::QueryResolved {
							session,
							context: task_context,
							kind: LookupKind::Video,
							result: Err(error),
						};
					}
				},
				other => other,
			};
			let kind = lookup_kind(&query);
			let result = match query {
				Query::Track(id) => resolver
					.resolve(&id, Priority::Interactive)
					.await
					.map(QueryResult::Video),
				Query::Search(text) => resolver
					.search(&text, Priority::Interactive)
					.await
					.map(QueryResult::Search),
				Query::Playlist(url) => resolver
					.flat_playlist(&url, playlist_limit)
					.await
					.map(|meta| QueryResult::Playlist { url, meta }),
				// 短縮リンクの行き先が再び短縮リンクになることは無い (`expand_short_link` は曲かプレイリストだけを返す)
				Query::Unsupported
				| Query::SoundCloudUnsupported
				| Query::NiconicoUnsupported
				| Query::SoundCloudShortLink(_)
				| Query::Empty => Err(ResolveError::Worker {
					code: ResolveErrorCode::UnsupportedUrl,
					message: String::new(),
				}),
			};
			GuildMessage::QueryResolved {
				session,
				context: task_context,
				kind,
				result,
			}
		});
	}

	/// `?p` の問い合わせの結果を受ける。
	///
	/// - 前のセッション (接続の失敗や退出の前) の結果なら捨てる。待ちの数も減らさない
	///   (待ちの数はセッションの終わりで 0 に戻してあり、今のセッションの問い合わせだけを数える)
	/// - 成功ならキューへ入れ、今の曲が無ければ次の曲を始める。失敗なら通知する
	///   (YouTube の利用制限とプールの一時停止は専用の文言。自動では取り直さない)
	///
	/// # 引数
	/// - `session`: 問い合わせを起動したときのセッションの番号
	/// - `context`: コマンドの発行元
	/// - `result`: 問い合わせの結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_query_resolved(session, context, kind, result).await;
	/// ```
	async fn on_query_resolved(
		&mut self,
		session: u64,
		context: CommandContext,
		kind: LookupKind,
		result: Result<QueryResult, ResolveError>,
	) {
		if !self.is_current_session(session) {
			tracing::debug!(
				guild = self.guild.get(),
				session,
				"前のセッションの ?p の結果を捨てます"
			);
			return;
		}
		self.pending_lookups = self.pending_lookups.saturating_sub(1);
		match result {
			Ok(found) => {
				self.enqueue_found(found, &context).await;
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "?p の問い合わせに失敗しました");
				self.notify_lookup(
					context.text_channel,
					plain(lookup_failure_key(&error, kind)),
				);
			}
		}
		self.continue_after_lookup().await;
	}

	/// `?p` の結果をキューへ入れた後 (または失敗を知らせた後) に、次の曲か先読みを始める。
	///
	/// - 音声セッションがあり今の曲が無ければ次の曲を始め、それ以外は先読みを進める
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.continue_after_lookup().await;
	/// ```
	async fn continue_after_lookup(&mut self) {
		if self.voice.is_some() && self.current.is_none() {
			self.start_next().await;
		} else {
			self.kick_prefetch().await;
		}
	}

	/// 問い合わせで見つかった曲をキューの末尾へ入れ、結果を通知する。
	///
	/// - 上限 (`queue_limit`) を超える分は入れない
	/// - プレイリストは追加数と断った数を通知する。1 曲ならすぐ再生しない場合だけ追加を通知する。
	///   復元の接続を待つ間 (`pending_restore`) は、保存されていた曲を先に再生するため、すぐ再生しない扱いにする
	/// - 動画 URL の解決結果は先読みの状態へ預け、再生時に解決し直さない
	/// - 接続を待つ間 (音声セッションが無い間) は、接続の後に最初に再生する曲 (残っていたキューの先頭、
	///   無ければ足した曲) の解決を、接続の完了を待たずに始める (`spawn_early_resolve`)。
	///   すぐ再生する解決済みの曲 (動画 URL) は、最初のチャンクを先に取り始める (`AudioBackend::warm_up`)
	/// - 動画 URL がライブ配信なら、キューに入れずに `error.live_unsupported` を通知する
	/// - 添付は添付の順に入れる。1 つなら動画 URL と同じく知らせ、2 つ以上ならプレイリストと同じく知らせる
	///   (名前は最初の添付の題名、URL は元のメッセージへのリンク)。最初の添付の解決結果は先読みの状態へ預ける
	///
	/// # 引数
	/// - `found`: 問い合わせの結果
	/// - `context`: コマンドの発行元 (依頼者と通知先)
	///
	/// # 戻り値
	/// キューへ入れた曲数。入れなかったら 0
	///
	/// # 呼び出し例
	/// ```ignore
	/// let added = self.enqueue_found(found, &context).await;
	/// ```
	async fn enqueue_found(&mut self, found: QueryResult, context: &CommandContext) -> u32 {
		let user = context.user;
		// ライブ配信には対応しない (PipeInput の出力を Songbird が読めないため)。キューに入れずに断る
		if let QueryResult::Video(stream) = &found {
			if stream.is_live {
				self.notify_lookup(context.text_channel, plain(keys::LIVE_UNSUPPORTED));
				return 0;
			}
		}
		// プレイリストのカードに出す URL と名前
		let mut playlist: Option<(String, Option<String>)> = None;
		// 途中までになった一覧の読めた曲数 (カードで知らせる)
		let mut partial: Option<u32> = None;
		let (items, stash, is_playlist) = match found {
			QueryResult::Video(stream) => {
				(vec![item_from_stream(&stream, user)], Some(stream), false)
			}
			QueryResult::Search(meta) => (vec![item_from_meta(meta, user)], None, false),
			QueryResult::Playlist { url, meta: list } => {
				playlist = Some((url, list.title.clone()));
				if list.truncated {
					partial = Some(u32::try_from(list.entries.len()).unwrap_or(u32::MAX));
				}
				let items = list
					.entries
					.into_iter()
					.map(|meta| item_from_meta(meta, user))
					.collect();
				(items, None, true)
			}
			QueryResult::Attachments(streams) => {
				let items = streams
					.iter()
					.map(|stream| item_from_stream(stream, user))
					.collect();
				let is_playlist = streams.len() > 1;
				if is_playlist {
					playlist = streams.first().map(|stream| {
						(
							track_url(&self.deps.config.ui, self.guild, &stream.key),
							Some(stream.title.clone()),
						)
					});
				}
				(items, streams.into_iter().next(), is_playlist)
			}
		};
		let first_item = items.first().cloned();
		// 1 曲だけのカードの画像。解決で分かった曲 (動画 URL、添付) だけが持つ
		let thumbnail = stash.as_ref().and_then(|stream| stream.thumbnail.clone());
		// 1 曲だけのカードのリンクに使う曲のページ (SoundCloud の番号の形の曲だけが使う)
		let webpage_url = stash.as_ref().and_then(|stream| stream.webpage_url.clone());
		let Some(title) = items.first().map(|item| item.title.clone()) else {
			self.notify_lookup(context.text_channel, plain(keys::PLAYLIST_EMPTY));
			return 0;
		};
		let limit = self.settings().await.queue_limit;
		let guild = self.guild;
		let store::Enqueued {
			appended,
			played_row,
			first,
		} = match self
			.write(move |c| store::enqueue(c, guild, &items, limit))
			.await
		{
			Ok(result) => result,
			Err(error) => {
				tracing::error!(guild = guild.get(), %error, "キューに追加できません");
				self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
				return 0;
			}
		};
		let before = appended.before;
		// 今の曲が無いのに playback_state に行があれば、前のセッションで戻せなかった曲。
		// 次のセッションの最初に先頭へ戻って先に鳴るため、足した曲はすぐには再生しない
		// (待機数は、その曲が今の曲になった後のキューの曲数のため数えない)
		let leftover = self.current.is_none() && played_row;
		// 復元の接続を待つ間は、接続の後に保存されていた曲を先に再生するため、すぐには再生しない
		let starts_now =
			self.current.is_none() && before == 0 && !leftover && self.pending_restore.is_none();
		if let (Some(stream), true) = (stash, appended.added > 0) {
			// 接続を待つ間にすぐ再生する曲は、最初のチャンクを先に取り始める
			if starts_now && self.voice.is_none() {
				self.deps.audio.warm_up(&stream);
			}
			self.prefetch.stash(stream);
		}
		// 接続を待つ間は、接続の後に最初に再生する曲の解決を先に始める (最初の音を早める)。
		// 前から残っていた曲があれば、足した曲でなくその曲になる
		let resolve_early =
			self.current.is_none() && self.pending_restore.is_none() && self.voice.is_none();
		if let Some(key) = first.filter(|_| resolve_early) {
			self.spawn_early_resolve(key);
		}
		let notice = if appended.added == 0 {
			let notice = with_args(keys::QUEUE_FULL, [(keys::ARG_LIMIT, limit.to_string())]);
			self.notify_lookup(context.text_channel, notice);
			return 0;
		} else if is_playlist {
			let (url, name) = playlist.unwrap_or_default();
			counted(PlaylistCard {
				guild,
				title: name,
				url,
				first_key: first_item.map(|item| item.key),
				added: appended.added,
				rejected: appended.rejected,
				partial,
				requester: user,
			})
		} else if starts_now {
			return appended.added;
		} else {
			let mut notice = titled(keys::QUEUED, &title);
			notice.card = first_item.map(|item| {
				Card::Queued(TrackCard {
					guild,
					key: item.key,
					title: item.title,
					duration_s: item.duration_s,
					thumbnail,
					webpage_url,
					requester: item.requester_id,
					waiting: before + appended.added,
				})
			});
			notice
		};
		self.notify(context.text_channel, notice);
		appended.added
	}

	/// 接続の完了を受ける。
	///
	/// - 古い接続 (セッションの番号が違う、または Connecting / Recovering でない) なら、別タスクで切断して捨てる
	///   (アクターは切断を待たない。バックエンドは Call の持ち主の記録で、新しい接続の Call に触れない)
	/// - 成功なら次の曲を始める。復元の接続なら保存されていた曲を、回復中なら今の曲を、保存した位置から再生する
	/// - 失敗なら通知し、`?leave` と同じくキューと `playback_state` を消して Idle に戻る
	///   (接続の前に問い合わせが終わってキューに入った曲を、次のセッションで再生しないため)
	/// - 復元の接続の失敗はキューを残す。保存されていた曲をキューの先頭へ戻し、`playback_state` を消す
	///   (`on_restore_connect_failed`、起動時の復元の手順)
	/// - 回復中の失敗は `on_rejoin_failed` が処理する
	///
	/// # 引数
	/// - `session`: 接続を起動したときのセッションの番号
	/// - `result`: 接続の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_connected(session, result).await;
	/// ```
	async fn on_connected(&mut self, session: u64, result: Result<VoiceLink, AudioError>) {
		let expected = session == self.session
			&& matches!(
				self.state,
				PlayerState::Connecting | PlayerState::Recovering
			);
		let rejoining = self.state == PlayerState::Recovering;
		match result {
			Ok(VoiceLink(voice)) if !expected => {
				tracing::debug!(guild = self.guild.get(), session, "古い接続を切断します");
				let limit = self.voice_limits().disconnect();
				tokio::spawn(disconnect_within(self.guild, limit, voice));
			}
			Err(error) if !expected => {
				tracing::debug!(guild = self.guild.get(), session, %error, "古い接続の失敗を無視します");
			}
			Ok(VoiceLink(voice)) => {
				self.attach_voice(voice);
				if let Some(startup) = self.startup.as_mut() {
					startup.connected = Some(startup.opened.elapsed());
				}
				if rejoining {
					self.on_rejoined().await;
				} else {
					if std::mem::take(&mut self.web_connect) {
						self.record_late(true, plain(operate::web_keys::JOINED));
					}
					self.state = PlayerState::Preparing;
					match self.pending_restore.take() {
						Some(saved) => self.start_restored(saved).await,
						None => self.start_next().await,
					}
				}
			}
			Err(error) if rejoining => self.on_rejoin_failed(error).await,
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "ボイスチャンネルに接続できません");
				if let Some(saved) = self.pending_restore.take() {
					self.on_restore_connect_failed(saved).await;
					return;
				}
				if let Some(channels) = self.channels {
					let notice = match &error {
						AudioError::Denied(denial) => denial_notice(denial, channels.voice),
						_ => plain(keys::CONNECT_FAILED),
					};
					if std::mem::take(&mut self.web_connect) {
						self.record_late(false, notice.clone());
						self.notify_outcome(channels.text, notice);
						// 画面からの参加は残したキューを流すためのものなので、失敗してもキューを消さない
						self.leave().await;
						return;
					}
					self.notify_outcome(channels.text, notice);
				}
				// 削除の失敗は leave_and_clear がログに残す。接続の失敗はすでに通知した
				let _ = self.leave_and_clear().await;
			}
		}
	}

	/// 処理の結果が `Next::Advance` なら次の曲へ進む。`Next::Stay` なら何もしない。
	///
	/// - 曲を飛ばしうる処理 (`start_track`、`play_stream`、`skip_or_halt` など) の後は、必ずこれを通す
	///
	/// # 引数
	/// - `next`: 処理の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.start_track(item).await;
	/// self.advance_if(next).await;
	/// ```
	pub(super) async fn advance_if(&mut self, next: Next) {
		if next == Next::Advance {
			self.start_next().await;
		}
	}

	/// 解決できた今の曲の再生を始める。曲を飛ばしたら次の曲へ進む。
	///
	/// - 解決の失敗の数え方 (`attempts`) に成功を記録してから再生する
	///
	/// # 引数
	/// - `stream`: 今の曲の解決結果 (解決の結果、または先読みの結果)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.play_resolved(stream).await;
	/// ```
	async fn play_resolved(&mut self, stream: ResolvedStream) {
		if let Some(current) = self.current.as_mut() {
			current.attempts.on_resolved();
		}
		let next = self.play_stream(stream).await;
		self.advance_if(next).await;
	}

	/// キューの先頭を次の曲にして再生を始める。
	///
	/// - 取り出しと `playback_state` の書き込みは 1 トランザクション
	/// - 取り出しに失敗したら、終わった曲の `playback_state` を消す (次の起動で再生し直さないため)。
	///   セッションでまだ曲を今の曲にしていなければ、行は前のセッションの曲なので消さない
	/// - 再生に失敗した曲は通知して飛ばし、次の曲へ進む
	/// - キューが空なら、問い合わせ待ちがあれば待ち、無ければ退出する
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.start_next().await;
	/// ```
	async fn start_next(&mut self) {
		let Some(channels) = self.channels else {
			return;
		};
		let popped = self.pop_next(channels).await;
		self.start_popped(popped).await;
	}

	/// キューの先頭を取り出し、`playback_state` を書く (1 トランザクション。`store::pop_next`)。
	///
	/// - アクターを借りない future を返す (`write` が返すもの)
	/// - セッションでまだ曲を今の曲にしていなければ (新しいセッションの最初の取り出し)、残っている
	///   `playback_state` の曲を先にキューの先頭へ戻してから取り出す (`store::pop_session_first`)。
	///   前のセッションでキューへ戻す書き込みに失敗した曲を、上書きで失わないため
	///
	/// # 引数
	/// - `channels`: `playback_state` に書くセッションの宛先
	///
	/// # 戻り値
	/// 取り出した曲。キューが空なら None
	///
	/// # エラー
	/// 書き込みの失敗 (やり直しても失敗したとき)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let popped = self.pop_next(channels).await;
	/// ```
	fn pop_next(
		&self,
		channels: SessionChannels,
	) -> impl Future<Output = Result<Option<NewQueueItem>, DbError>> + Send + 'static {
		let guild = self.guild;
		let first_of_session = !self.played_in_session;
		self.write(move |c| {
			if first_of_session {
				store::pop_session_first(c, guild, channels)
			} else {
				store::pop_next(c, guild, channels)
			}
		})
	}

	/// 終えた曲の記録に要る値を集める (ギルドの設定のループの上限を読む)。
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 戻り値
	/// 記録に要る値
	///
	/// # 呼び出し例
	/// ```ignore
	/// let record = self.finished_record(finished).await;
	/// ```
	async fn finished_record(&mut self, finished: CurrentTrack) -> FinishedRecord {
		let loop_limit = self.settings().await.loop_limit();
		FinishedRecord {
			item: finished.item,
			played_at: finished.started_at,
			loop_limit,
		}
	}

	/// 終えた曲 (終了、または `?skip` で飛ばした曲) を記録し、次の曲を始める。
	///
	/// - 記録と次の曲の取り出しは 1 回の書き込み (1 トランザクション) で行う (`store::finish_and_pop_next`)。
	///   ループ中は終えた曲をキューの末尾へ戻してから取り出す
	/// - 再生を始めていた曲だけを履歴に記録する。記録の失敗はログに残すだけで、取り出しは続ける
	/// - 取り出しに失敗したときの扱いは `start_next` と同じ
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.finish_and_start_next(finished).await;
	/// ```
	async fn finish_and_start_next(&mut self, finished: CurrentTrack) {
		let Some(channels) = self.channels else {
			self.record_finished(finished).await;
			return;
		};
		let FinishedRecord {
			item,
			played_at,
			loop_limit,
		} = self.finished_record(finished).await;
		let guild = self.guild;
		let popped = self
			.write(move |c| {
				store::finish_and_pop_next(c, guild, &item, played_at, loop_limit, channels)
			})
			.await;
		self.start_popped(popped).await;
	}

	/// 取り出した曲で再生を始める。曲を飛ばしたら、次の曲を取り出して繰り返す。
	///
	/// - 取り出しに失敗したら、終わった曲の `playback_state` を消す (次の起動で再生し直さないため)。
	///   セッションでまだ曲を今の曲にしていなければ、行は前のセッションの曲なので消さない
	/// - キューが空なら、問い合わせ待ちがあれば待ち、無ければ退出する
	///
	/// # 引数
	/// - `popped`: 取り出しの結果 (`store::pop_next` などの戻り値)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.start_popped(popped).await;
	/// ```
	async fn start_popped(&mut self, mut popped: Result<Option<NewQueueItem>, DbError>) {
		loop {
			let item = match popped {
				Ok(Some(item)) => item,
				Ok(None) => {
					self.wait_or_leave(true).await;
					return;
				}
				Err(error) => {
					tracing::error!(guild = self.guild.get(), %error, "次の曲を取り出せません");
					// 曲を今の曲にする前の行は前のセッションの曲 (戻せなかった曲) のため消さない
					if self.played_in_session {
						self.discard_saved_state().await;
					}
					self.wait_or_leave(false).await;
					return;
				}
			};
			if self.start_track(item).await == Next::Stay {
				return;
			}
			let Some(channels) = self.channels else {
				return;
			};
			popped = self.pop_next(channels).await;
		}
	}

	/// 曲を今の曲にして再生を始める。世代を 1 つ進める。
	///
	/// - 準備済み (`preload`) の曲、解決済みの曲の順に使う。どちらも無ければ解決を別タスクで始める。
	///   接続を待つ間に始めた解決 (`spawn_early_resolve`) の最中なら、解決を重ねずにその結果を待つ
	/// - 準備済みの曲を始められなければ、バックエンドから捨ててから解決済みのストリームで作り直す
	/// - `playback_state` は呼び出し側が書いておく
	///
	/// # 引数
	/// - `item`: 今の曲にする曲
	///
	/// # 戻り値
	/// 再生を始めた、または解決を始めたら `Next::Stay`。再生に失敗して曲を飛ばしたら `Next::Advance`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.start_track(item).await; self.advance_if(next).await;
	/// ```
	async fn start_track(&mut self, item: NewQueueItem) -> Next {
		let key = item.key.clone();
		self.set_current(Some(item));
		self.state = PlayerState::Preparing;
		if let Some((track, started)) = self.prefetch.take_preloaded(&key) {
			if self.start_preloaded(track, started).await {
				return Next::Stay;
			}
			self.drop_preloaded(track).await;
		}
		if let Some(stream) = self.take_stream_or_resolve(key) {
			return self.play_stream(stream).await;
		}
		if self.slow.is_none() {
			self.slow = Some(Instant::now() + self.slow_threshold());
		}
		Next::Stay
	}

	/// 今の曲の解決結果を用意する。預けた結果 (先読み・`?p` の解決) があれば返し、無ければ解決を始めて None を返す。
	///
	/// - 接続を待つ間に始めた解決 (`spawn_early_resolve`) の最中なら、重ねて解決せずにその結果を待つ (`on_prefetched`)
	/// - 今の曲に取り直しの指定がある、または PipeInput で流す (曲の失敗の後) ときは、預けた結果を使わずに解決する
	///   (`spawn_resolve` が取り直しと目録の要否を決めるため)
	/// - 曲の開始、起動時の復元、回復の再接続の後に使う
	///
	/// # 引数
	/// - `key`: 今の曲
	///
	/// # 戻り値
	/// 預けた解決結果。解決を始めた、または先行の解決を待つなら None (結果は後でメッセージで届く)
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(stream) = self.take_stream_or_resolve(key) { self.play_resolved(stream).await; }
	/// ```
	pub(super) fn take_stream_or_resolve(&mut self, key: TrackKey) -> Option<ResolvedStream> {
		let fresh_only = self
			.current
			.as_ref()
			.is_some_and(|current| current.refresh || current.use_pipe);
		if !fresh_only {
			if let Some(stream) = self.prefetch.take_stream(&key) {
				return Some(stream);
			}
		}
		if !self.prefetch.is_early(&key) {
			self.spawn_resolve(key);
		}
		None
	}

	/// キューが空のときの処理。問い合わせ待ちがあれば Preparing で待ち、無ければ待つか退出する。
	///
	/// - キューを読み切った (`completed`) とき、接続していて `playback.linger_secs` が 0 でなければ、
	///   退出せずにその秒数だけ Preparing のまま待つ (`linger`)。待つ間の `?p` は接続を省いて次の曲へ進む
	/// - 待たずに退出したら、退出の後にセッションのテキストチャンネルへ `play.completed` を送る。待つときは待ち始めに送る。
	///   ただし `completed` が false のとき、またはこのセッションで 1 曲も今の曲にしていないときは送らない
	///   (例: 最初の `?p` の問い合わせの失敗、ライブ配信を断ったとき。失敗の通知はすでに出ている)
	/// - 1 曲も今の曲にしていないのに準備中のメッセージが残っていれば (接続を待つ間に `?clear` されたなど)、
	///   `error.queue_empty` で置き換える
	///
	/// # 引数
	/// - `completed`: キューを読み切って空になったら true。取り出しが DB のエラーで失敗したら false
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.wait_or_leave(true).await;
	/// ```
	async fn wait_or_leave(&mut self, completed: bool) {
		self.set_current(None);
		if self.pending_lookups > 0 {
			self.state = PlayerState::Preparing;
			return;
		}
		// 接続や準備を待つ間にキューが空になり、何も再生しなかった。準備中のメッセージを残さない
		if let Some(channel) = self
			.preparing_in
			.filter(|_| completed && !self.played_in_session)
		{
			self.notify_outcome(channel, plain(keys::QUEUE_EMPTY));
		}
		// 退出で消えるので、先に控える
		let channels = self.channels;
		let played = self.played_in_session;
		let linger = Duration::from_secs(self.deps.config.playback.linger_secs);
		let lingers = completed && !linger.is_zero() && self.voice.is_some();
		if let Some(channels) = channels.filter(|_| lingers) {
			tracing::debug!(
				guild = self.guild.get(),
				secs = linger.as_secs(),
				"キューを流し終えたため、接続したまま待ちます"
			);
			self.state = PlayerState::Preparing;
			self.slow = None;
			self.startup = None;
			self.linger = Some(Instant::now() + linger);
			if played {
				self.notify(channels.text, plain(keys::COMPLETED));
			}
			return;
		}
		self.leave().await;
		if let (Some(channels), true, true) = (channels, completed, played) {
			self.notify(channels.text, plain(keys::COMPLETED));
		}
	}

	/// 準備済みの曲の再生を始める。
	///
	/// # 引数
	/// - `track`: `preload` で得た識別子
	/// - `started`: 準備したときの解決で分かった形式・画像の URL・長さ
	///
	/// # 戻り値
	/// 始めたら true。失敗したら false (呼び出し側は解決済みのストリームで作り直す)
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.start_preloaded(track, started).await { return; }
	/// ```
	async fn start_preloaded(&mut self, track: TrackId, started: StartedStream) -> bool {
		match self.call_voice(|voice| voice.start_preloaded(track)).await {
			Ok(()) => {
				self.on_started(track, started, false).await;
				true
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "準備済みの曲を始められません。作り直します");
				false
			}
		}
	}

	/// 解決済みのストリームで今の曲を再生する。
	///
	/// - 位置と方式は今の曲の `start_at` と `use_pipe` に従う (失敗や回復の後の再開)
	/// - 時間切れなら曲は飛ばさない。セッションが壊れたとみなし、回復の後に再生し直す
	/// - 失敗は曲に固有でない飛ばしとして数え、続いていれば飛ばさずに再生を止める (`skip_or_halt`)
	/// - ライブ配信は再生せず、曲に固有の飛ばしとして `error.live_skipped` を通知する
	///
	/// # 引数
	/// - `stream`: 今の曲のストリーム
	///
	/// # 戻り値
	/// 始めた、回復を待つ、または再生を止めたなら `Next::Stay`。失敗して曲を飛ばしたら (通知済み) `Next::Advance`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.play_stream(stream).await; self.advance_if(next).await;
	/// ```
	async fn play_stream(&mut self, stream: ResolvedStream) -> Next {
		// 検索やプレイリストで入った曲は、解決して初めてライブ配信と分かる。曲に固有の理由として飛ばす
		if stream.is_live {
			tracing::info!(guild = self.guild.get(), key = %stream.key.log_label(), "ライブ配信のため飛ばします");
			return self.skip_or_halt(keys::LIVE_SKIPPED, true).await;
		}
		let volume = self.settings().await.volume;
		let (start_at, force_pipe, paused) = self
			.current
			.as_ref()
			.map(|current| (current.start_at, current.use_pipe, current.pause_on_start))
			.unwrap_or_default();
		let started = StartedStream::of(&stream);
		// 一時停止に戻す曲は、一時停止のまま載せる (始めてから止めると一瞬音が出るため)
		let request = play_request(stream, volume, start_at, force_pipe, paused);
		let limit = self.voice_limits().play();
		match self
			.call_voice_within(limit, move |voice| voice.play(request))
			.await
		{
			Ok(track) => {
				self.on_started(track, started, paused).await;
				Next::Stay
			}
			Err(AudioError::Timeout) => {
				tracing::warn!(
					guild = self.guild.get(),
					"再生の開始が時間切れになりました。回復の後に再生し直します"
				);
				Next::Stay
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "曲を再生できません");
				self.skip_or_halt(keys::TRACK_SKIPPED, false).await
			}
		}
	}

	/// 再生の開始を記録し、通知して先読みを進める。
	///
	/// - 再生中の通知は曲ごとに 1 回。失敗や回復の後の再開では通知しない。復元の曲は復元のカード (再開箇所付き) を送る
	/// - 最初の再生では、カードの待機数と先読みの対象をキューから 1 回で読む (復元の曲も同じ)
	/// - 一時停止に戻す予定 (`pause_on_start`) のある曲は一時停止のまま載せてある (`play_stream`) ため、
	///   音声は呼ばずに Paused として記録する (通知の前に)。
	///   準備済みの曲 (`start_preloaded`) は、キューから取り出したばかりで予定を持たないため一時停止にならない
	/// - 作り直した曲 (2 回目以降の再生) は、始めた位置と一時停止の状態をすぐ保存する
	///   (`?rejoin` の前に一時停止中として保存した状態を、再開した状態に直すため)
	/// - 取得の不調による飛ばしの連続 (`skip_streak`) は数え直さない (取得の不調では始まった直後に失敗するため。
	///   曲が流れた時間、曲の終わり、利用者の操作で数え直す)
	/// - 長さの分からない (None か 0 の) 曲 (Bandcamp のアルバムの曲など) は、解決で分かった長さを当てる
	/// - SoundCloud の曲は、題名をいつも解決で分かった題名に替える (プレイリストの要素の仮の題名を直すため)。
	///   解決の題名が空なら替えない。YouTube と Bandcamp の曲の題名は替えない
	/// - 替えた長さと題名は今の曲 (`current.item`) に持つため、再生中の通知とカード、`?np`、履歴に出る。
	///   今の曲をキューへ戻すとき (ループで末尾へ戻す、`?pn` などで先頭へ戻す) も、替えた値で戻す (意図した動き)。
	///   ほかのキューの行と、すでに書いた `playback_state` の行は書き換えない
	///
	/// # 引数
	/// - `track`: 再生を始めた曲の識別子
	/// - `started`: 解決で分かった形式 (曲の失敗の後の取り直しで同じ形式に固定する)・画像の URL・長さ・題名・
	///   曲のページの URL
	/// - `loaded_paused`: 一時停止のまま載せたか (`PlayRequest::paused`。今の曲の `pause_on_start` と同じ)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_started(track, StartedStream::of(&stream), false).await;
	/// ```
	async fn on_started(&mut self, track: TrackId, started: StartedStream, loaded_paused: bool) {
		let Some(current) = self.current.as_mut() else {
			return;
		};
		let StartedStream {
			format_id,
			thumbnail,
			duration_s,
			title,
			webpage_url,
		} = started;
		let first_start = current.started_at.is_none();
		current.mark_started(track, now_secs());
		current.format_id = Some(format_id);
		// 0 も不明として扱う (表示の `format_duration` と同じ)
		if current.item.duration_s.filter(|secs| *secs > 0).is_none() {
			current.item.duration_s = duration_s;
		}
		if current.item.key.kind() == TrackKind::SoundCloud && !title.is_empty() {
			current.item.title = title;
		}
		let start_at = current.start_at;
		let resume_at = current.restored.then_some(start_at);
		self.state = PlayerState::Playing;
		self.slow = None;
		// 健全性の猶予は、この曲の開始 (`TrackStarted`) が届いてから数える
		self.sup.started_at = None;
		if loaded_paused {
			self.mark_paused_after_restart();
		}
		self.log_startup();
		if first_start {
			let Some(item) = self.current.as_ref().map(|current| current.item.clone()) else {
				return;
			};
			// カード (再生中・復元) の待機数と先読みの対象を、1 回の読み取りでまとめて読む
			match self.read_queue_head().await {
				Ok((waiting, upcoming)) => {
					self.announce_start(&item, waiting, thumbnail, webpage_url, resume_at);
					self.prefetch_upcoming(upcoming).await;
				}
				Err(error) => {
					tracing::warn!(guild = self.guild.get(), %error, "キューを読めません。待機数を 0 として扱い、先読みしません");
					self.announce_start(&item, 0, thumbnail, webpage_url, resume_at);
				}
			}
			return;
		}
		let paused = self.persisted_paused();
		self.persist_position(start_at, paused).await;
		self.kick_prefetch().await;
	}

	/// セッションの最初の曲の再生を頼んだときに、セッションの始めからの時間を INFO に 1 行残す。
	///
	/// - 記録はセッションごとに 1 回だけ出し、出したら捨てる (曲の作り直しや次の曲では出さない)
	/// - 時間は再生を頼んだ時点まで。入力の最初の取得と送信の始まりは含まない。
	///   曲の開始を受けた時点までの時間は `on_track_started` が別に出す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.log_startup();
	/// ```
	fn log_startup(&mut self) {
		let Some(startup) = self.startup.take() else {
			return;
		};
		self.first_audio_from = Some(startup.opened);
		tracing::info!(
			guild = self.guild.get(),
			elapsed_ms = startup.opened.elapsed().as_millis() as u64,
			connect_ms = startup
				.connected
				.map(|connected| connected.as_millis() as u64),
			"セッションの最初の曲の再生を頼みました"
		);
	}

	/// キューの曲数と、先頭から `playback.prefetch_tracks` 曲の動画を DbReader から 1 回で読む。
	///
	/// # 戻り値
	/// キューの曲数と、先頭からの動画 (キューの順)
	///
	/// # エラー
	/// 読み取りの失敗
	///
	/// # 呼び出し例
	/// ```ignore
	/// let (waiting, upcoming) = self.read_queue_head().await?;
	/// ```
	async fn read_queue_head(&mut self) -> Result<(u32, Vec<TrackKey>), DbError> {
		let guild = self.guild;
		let depth = self.prefetch.depth();
		self.deps
			.db
			.reader
			.read(move |c| {
				let count = queue::count(c, guild)?;
				let upcoming = queue::peek(c, guild, depth)?
					.into_iter()
					.map(|q| q.item.key)
					.collect();
				Ok((count, upcoming))
			})
			.await
	}

	/// 今の曲から外した曲を、飛ばしたこととして曲名を添えて通知し、今の曲を空にする。
	///
	/// - 取得の不調による飛ばしの連続を数える場面では `skip_or_halt` を使う
	/// - 外した曲の記録 (履歴、ループ) は呼び出し側が決める
	///
	/// # 引数
	/// - `key`: 通知のキー (理由ごとの文面。曲名を差し込む)
	/// - `skipped`: 今の曲から外した曲 (`self.current.take()` の値)。None なら通知しない
	///
	/// # 呼び出し例
	/// ```ignore
	/// let skipped = self.current.take();
	/// self.skip_current(keys::TRACK_SKIPPED, skipped.as_ref());
	/// ```
	pub(super) fn skip_current(&mut self, key: &'static str, skipped: Option<&CurrentTrack>) {
		if let (Some(current), Some(channels)) = (skipped, self.channels) {
			self.notify_outcome(channels.text, titled_code(key, &current.item.title));
		}
		self.set_current(None);
	}

	/// 今の曲の解決を別タスクで始める。結果は今の世代を添えた `Resolved` で届く。
	///
	/// - 今の曲に取り直しの指定 (曲の失敗の後) があれば、キャッシュを使わずに同じ形式で取り直す
	/// - PipeInput で流す SoundCloud とニコニコ動画の曲は、取り直しの指定の有無によらず、断片の目録を作らずに
	///   取り直す (`refresh_without_index`)。PipeInput は目録を使わないため、断片の取得と待ちを省き、目録の失敗で
	///   飛ばされないようにする (回復の再接続のように、取り直しの指定が下りた後の解決も含む)。
	///   どちらも HLS の解決結果はキャッシュに書かないため、ワーカーへの問い合わせは 1 回のまま
	///
	/// # 引数
	/// - `key`: 今の曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_resolve(key);
	/// ```
	fn spawn_resolve(&mut self, key: TrackKey) {
		let generation = self.generation;
		let resolver = self.deps.resolver.clone();
		let plan = self
			.current
			.as_ref()
			.filter(|current| current.item.key == key)
			.map(|current| {
				let without_index = current.use_pipe && key.kind().builds_hls_index();
				(current.refresh, without_index, current.format_id.clone())
			});
		let kind = TaskKind::Resolve {
			generation,
			key: key.clone(),
		};
		self.spawn_task(kind, async move {
			let result = match plan {
				Some((_, true, format_id)) => {
					resolver
						.refresh_without_index(&key, format_id.as_deref())
						.await
				}
				Some((true, false, format_id)) => {
					resolver.refresh(&key, format_id.as_deref()).await
				}
				_ => resolver.resolve(&key, Priority::Interactive).await,
			};
			GuildMessage::Resolved {
				generation,
				key,
				result,
			}
		});
	}

	/// 今の曲の解決結果を受ける。
	///
	/// - 世代が違う、曲が違う、または再生を始めた後なら捨てる (古い結果で再生を始めない)
	/// - 失敗ならエラーコードごとに、やり直すか飛ばすかを決める (`on_resolve_failed`)
	/// - 飛ばした、または再生に失敗したら次の曲へ進む
	///
	/// # 引数
	/// - `generation`: 解決を始めたときの世代
	/// - `key`: 解決した曲
	/// - `result`: 解決結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_resolved(generation, key, result).await;
	/// ```
	async fn on_resolved(
		&mut self,
		generation: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	) {
		let fresh = self.current.as_ref().is_some_and(|current| {
			current.generation == generation && current.is_preparing() && current.item.key == key
		});
		if !fresh {
			tracing::debug!(
				guild = self.guild.get(),
				generation,
				"古い解決結果を捨てます"
			);
			return;
		}
		match result {
			Ok(stream) => self.play_resolved(stream).await,
			Err(error) => {
				let next = self.on_resolve_failed(&error).await;
				self.advance_if(next).await;
			}
		}
	}

	/// 先読みの解決結果を受け、先読みを進める。
	///
	/// - 前のセッションの結果なら捨てる (今のセッションの解決中の記録を消したり、失敗の記録を残したりしない)
	/// - 失敗した曲は再生するときに通常の優先度で解決し直す
	/// - 先行の解決 (`spawn_early_resolve`) の結果で、今の曲がその結果を待っていれば、今の曲の解決の結果として
	///   扱う (`on_resolved`。失敗もエラーコードごとの手順に乗る)。待っていなければ先読みの結果として預ける
	/// - 先行の解決が接続より先に成功したら、最初のチャンクを先に取り始める (`AudioBackend::warm_up`)
	///
	/// # 引数
	/// - `session`: 先読みを起動したときのセッションの番号
	/// - `key`: 解決した曲
	/// - `result`: 解決結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_prefetched(session, key, result).await;
	/// ```
	async fn on_prefetched(
		&mut self,
		session: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	) {
		if !self.is_current_session(session) {
			tracing::debug!(
				guild = self.guild.get(),
				session,
				"前のセッションの先読みの結果を捨てます"
			);
			return;
		}
		let early = self.prefetch.take_early(&key);
		if early && self.waiting_for(&key) {
			if let Some(generation) = self.current.as_ref().map(|current| current.generation) {
				self.on_resolved(generation, key, result).await;
				return;
			}
		}
		// 接続より先に終わった先行の解決は、最初のチャンクを先に取り始める
		if let (true, None, Ok(stream)) = (early, self.voice.as_ref(), &result) {
			self.deps.audio.warm_up(stream);
		}
		if let Err(error) = &result {
			tracing::warn!(guild = self.guild.get(), key = %key.log_label(), %error, "先読みに失敗しました");
		}
		let succeeded = result.is_ok();
		self.prefetch.complete(key.clone(), result);
		if succeeded && self.waiting_for(&key) {
			// 今の曲が同じ曲の解決を待っていれば、その解決を待たずに先読みの結果で始める。
			// 遅れて届く今の曲の解決結果は、再生を始めた後なので捨てられる
			if let Some(stream) = self.prefetch.take_stream(&key) {
				self.play_resolved(stream).await;
				return;
			}
		}
		self.kick_prefetch().await;
	}

	/// 今の曲がこの曲の解決を待っているか (先読みの結果をそのまま使えるか)。
	///
	/// - 準備中で、取り直しの指定 (曲の失敗の後の同じ形式での取り直し) が無いときだけ true
	///
	/// # 引数
	/// - `key`: 先読みで解決した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.waiting_for(&key) { ... }
	/// ```
	fn waiting_for(&self, key: &TrackKey) -> bool {
		self.voice.is_some()
			&& self.current.as_ref().is_some_and(|current| {
				current.is_preparing() && !current.refresh && current.item.key == *key
			})
	}

	/// 先読みを進める。キューを変えた後にも呼ぶ。
	///
	/// - `preload` 済みの曲がキューの先頭 (次の曲) でなくなっていれば、バックエンドから捨てる。
	///   これは再生中でなくても行う
	/// - 再生中 (一時停止を含む) なら、キューの先頭から `playback.prefetch_tracks` 曲を読み、
	///   先頭が解決済みなら `preload` し、未解決の曲があれば 1 曲だけ解決を始める
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.kick_prefetch().await;
	/// ```
	async fn kick_prefetch(&mut self) {
		if !self.prefetch_wanted() {
			return;
		}
		let guild = self.guild;
		let depth = self.prefetch.depth();
		let upcoming: Vec<TrackKey> = match self
			.deps
			.db
			.reader
			.read(move |c| queue::peek(c, guild, depth))
			.await
		{
			Ok(items) => items.into_iter().map(|q| q.item.key).collect(),
			Err(error) => {
				tracing::warn!(guild = guild.get(), %error, "先読みのためにキューを読めません");
				return;
			}
		};
		self.prefetch_upcoming(upcoming).await;
	}

	/// 先読みを見直す必要があるか (`kick_prefetch` の前提)。
	///
	/// # 戻り値
	/// 接続していて、再生中 (一時停止を含む) か準備済みの曲があれば true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !self.prefetch_wanted() { return; }
	/// ```
	fn prefetch_wanted(&self) -> bool {
		let playing = matches!(self.state, PlayerState::Playing | PlayerState::Paused);
		self.voice.is_some() && (playing || self.prefetch.has_preloaded())
	}

	/// 読み込み済みのキューの先頭で先読みを進める (`kick_prefetch` の読み取りの後半)。
	///
	/// - 前提 (`prefetch_wanted`) を満たさなければ何もしない
	///
	/// # 引数
	/// - `upcoming`: キューの先頭から `playback.prefetch_tracks` 曲の動画 (キューの順)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.prefetch_upcoming(upcoming).await;
	/// ```
	async fn prefetch_upcoming(&mut self, mut upcoming: Vec<TrackKey>) {
		if !self.prefetch_wanted() {
			return;
		}
		self.append_looped_current(&mut upcoming).await;
		if let Some(track) = self.prefetch.take_stale_preload(upcoming.first()) {
			self.drop_preloaded(track).await;
		}
		if !matches!(self.state, PlayerState::Playing | PlayerState::Paused) {
			return;
		}
		let plan = self.prefetch.plan(&upcoming);
		if let Some(key) = plan.abandoned {
			self.abort_prefetch(&key);
		}
		if let Some(stream) = plan.preload {
			self.preload(stream).await;
		}
		if let Some(key) = plan.resolve {
			self.spawn_prefetch(key, Priority::Prefetch);
		}
	}

	/// ループ中でキューの曲が先読みの曲数に満たなければ、今の曲を先読みの並びの末尾に足す。
	///
	/// - 今の曲はキューから取り出してあり、終わるとキューの末尾へ戻ってから取り出される。足さないと、
	///   キューが空 (1 曲だけのループ) のときに次の周の曲を準備できず、毎周の継ぎ目で解決からやり直す
	/// - 今の曲がすでに並びにあれば足さない
	///
	/// # 引数
	/// - `upcoming`: キューの先頭からの曲 (キューの順)。足すときは末尾に足す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.append_looped_current(&mut upcoming).await;
	/// ```
	async fn append_looped_current(&mut self, upcoming: &mut Vec<TrackKey>) {
		let short = u32::try_from(upcoming.len()).unwrap_or(u32::MAX) < self.prefetch.depth();
		let Some(key) = self
			.current
			.as_ref()
			.map(|current| current.item.key.clone())
			.filter(|key| short && !upcoming.contains(key))
		else {
			return;
		};
		if self.settings().await.loop_limit().is_some() {
			upcoming.push(key);
		}
	}

	/// 先読みの解決を別タスクで始める。結果は今のセッションの番号を添えた `Prefetched` で届く。
	///
	/// - 結果は今のセッションの番号で照合する。退出やセッションの終わりの後の結果は捨てる
	///
	/// # 引数
	/// - `key`: 解決する曲
	/// - `priority`: 先読みは `Priority::Prefetch`、先行の解決は `Priority::Interactive`
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_prefetch(key, Priority::Prefetch);
	/// ```
	fn spawn_prefetch(&mut self, key: TrackKey, priority: Priority) {
		let resolver = self.deps.resolver.clone();
		let session = self.session;
		let kind = TaskKind::Prefetch {
			session,
			key: key.clone(),
		};
		self.spawn_task(kind, async move {
			let result = resolver.resolve(&key, priority).await;
			GuildMessage::Prefetched {
				session,
				key,
				result,
			}
		});
	}

	/// 接続を待つ間に、すぐ再生する曲の解決を別タスクで始める (先行の解決)。結果は `Prefetched` で届く。
	///
	/// - 優先度は `Priority::Interactive` (利用者が最初の音を待っているため)
	/// - 同じ曲の先行の解決の最中、解決済み、失敗した後なら始めない (`Prefetcher::begin_early`)
	/// - 結果は今のセッションの番号で照合する。退出やセッションの終わりの後の結果は捨てる
	///
	/// # 引数
	/// - `key`: すぐ再生する曲 (キューの先頭、または復元の曲)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_early_resolve(item.key.clone());
	/// ```
	fn spawn_early_resolve(&mut self, key: TrackKey) {
		if !self.prefetch.begin_early(&key) {
			return;
		}
		tracing::debug!(guild = self.guild.get(), key = %key.log_label(), "接続を待つ間に解決を始めます");
		self.spawn_prefetch(key, Priority::Interactive);
	}

	/// 次の曲を `preload` で準備する。失敗したらその曲では繰り返さない。
	///
	/// - ライブ配信は準備しない (準備の失敗として扱う)。再生の直前に解決し直され、`play_stream` で飛ばす
	/// - PipeInput で再生する曲 (断片の目録を持たない https 以外の配信) は準備しない。準備の時点で yt-dlp を
	///   起動し、今の曲が終わるまでプロセスと接続を持ち続けるため。解決の結果は先読みの状態に残し、再生を始めるときに使う
	///
	/// # 引数
	/// - `stream`: 次の曲のストリーム
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.preload(stream).await;
	/// ```
	async fn preload(&mut self, stream: ResolvedStream) {
		let key = stream.key.clone();
		// ライブ配信と PipeInput の曲は準備しない (ライブ配信は play_stream で飛ばす)
		if stream.uses_pipe() {
			self.prefetch.mark_preload_failed(key);
			return;
		}
		let started = StartedStream::of(&stream);
		let volume = self.settings().await.volume;
		let request = play_request(stream, volume, Duration::ZERO, false, false);
		let limit = self.voice_limits().play();
		match self
			.call_voice_within(limit, move |voice| voice.preload(request))
			.await
		{
			Ok(track) => self.prefetch.mark_preloaded(key, track, started),
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "次の曲を準備できません");
				self.prefetch.mark_preload_failed(key);
			}
		}
	}

	/// 再生の開始のイベントを受ける。
	///
	/// - 状態は `play` の成功で変えているため、状態は変えない
	/// - 今の曲なら、健全性の猶予の起点をこの時刻にする (それまでは判定しない)
	/// - セッションの最初の曲なら、セッションの始めからの時間を INFO に 1 回だけ残す (入力の準備と解析を含む)
	/// - 今の曲でなければログに残すだけ
	///
	/// # 引数
	/// - `track`: 始まった曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_track_started(track);
	/// ```
	fn on_track_started(&mut self, track: TrackId) {
		let is_current = self
			.current
			.as_ref()
			.is_some_and(|current| current.track == Some(track));
		tracing::debug!(
			guild = self.guild.get(),
			track = track.0,
			is_current,
			"曲が始まりました"
		);
		if is_current {
			self.sup.started_at = Some(Instant::now());
			self.sup.judge.reset();
			if let Some(opened) = self.first_audio_from.take() {
				tracing::info!(
					guild = self.guild.get(),
					elapsed_ms = opened.elapsed().as_millis() as u64,
					"セッションの最初の曲の開始を受けました"
				);
			}
		}
	}

	/// 曲の終了を受ける。
	///
	/// - 今の曲でなければ無視する
	/// - 曲が最後まで流れたため、取得の不調による飛ばしの連続 (`skip_streak`) を数え直す
	/// - 履歴に記録し、ループ中ならキューの末尾へ戻してから、次の曲を始める (`finish_and_start_next`)
	///
	/// # 引数
	/// - `track`: 終わった曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_track_ended(track).await;
	/// ```
	async fn on_track_ended(&mut self, track: TrackId) {
		let Some(finished) = self.current.take_if(|current| current.track == Some(track)) else {
			tracing::debug!(
				guild = self.guild.get(),
				track = track.0,
				"今の曲ではない終了を無視します"
			);
			return;
		};
		self.sup.skip_streak = 0;
		self.set_current(None);
		self.finish_and_start_next(finished).await;
	}

	/// 終えた曲を記録するだけで、次の曲は取り出さない (セッションの宛先が無いとき、曲に固有でない理由で飛ばしたとき)。
	///
	/// - 再生を始めていた曲だけを履歴に記録する
	/// - ループ中ならキューの末尾へ戻す (飛ばした曲も戻す)
	/// - 書き込みに失敗したらログに残すだけ
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.record_finished(finished).await;
	/// ```
	pub(super) async fn record_finished(&mut self, finished: CurrentTrack) {
		let FinishedRecord {
			item,
			played_at,
			loop_limit,
		} = self.finished_record(finished).await;
		let guild = self.guild;
		if let Err(error) = self
			.write(move |c| store::finish(c, guild, &item, played_at, loop_limit))
			.await
		{
			tracing::error!(guild = guild.get(), %error, "終わった曲を記録できません");
		}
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

	/// 切断して Idle に戻る。キューと `playback_state` は消さない。
	///
	/// - キューが空になったときに使う (`playback_state` は取り出しのときに消してある)
	/// - `preload` 済みの曲があれば、切断の前にバックエンドから捨てる
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.leave().await;
	/// ```
	async fn leave(&mut self) {
		self.leave_while(std::future::ready(())).await;
	}

	/// `preload` 済みの曲を捨ててから、切断と `work` (DB の書き込みなど) を並行して行い、
	/// 両方の終わりを待って Idle に戻る。
	///
	/// - 退出の応答が、切断と書き込みの合計でなく長い方の時間で済むようにする
	/// - `work` はアクターを借りない future にする (`write` が返すもの)
	///
	/// # 引数
	/// - `work`: 切断と並行して待つ処理
	///
	/// # 戻り値
	/// `work` の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// let result = self.leave_while(self.write(move |c| store::clear_session(c, guild))).await;
	/// ```
	async fn leave_while<T>(&mut self, work: impl Future<Output = T>) -> T {
		self.drop_preload_before_leave().await;
		let guild = self.guild;
		let limit = self.voice_limits().disconnect();
		let session = self.voice.take();
		let disconnect = async move {
			if let Some(session) = session {
				disconnect_within(guild, limit, session).await;
			}
		};
		let ((), result) = tokio::join!(disconnect, work);
		self.reset_to_idle();
		result
	}

	/// 退出の前に、`preload` 済みの曲をバックエンドから捨てる (切断の前に行う)。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.drop_preload_before_leave().await;
	/// ```
	async fn drop_preload_before_leave(&mut self) {
		if let Some(track) = self.prefetch.take_stale_preload(None) {
			self.drop_preloaded(track).await;
		}
	}

	/// 切断して Idle に戻り、キューと `playback_state` を消す (`?leave`、自動退出、接続の失敗)。
	///
	/// - `preload` 済みの曲を捨ててから、切断と DB の削除を並行して行い、両方の終わりを待つ
	/// - 起動中の処理は止め、遅れて届いた結果はセッションの番号と世代で捨てる。退出の後に再生は始まらない
	/// - DB の削除に失敗したらログに残してエラーを返す (切断と Idle への遷移は済ませる)
	///
	/// # 戻り値
	/// キューと `playback_state` を消せたら `Ok(())`
	///
	/// # エラー
	/// 削除の失敗 (やり直しても失敗したとき)。呼び出し側は成功の通知の代わりに `error.save_failed` を送る
	///
	/// # 呼び出し例
	/// ```ignore
	/// let key = if self.leave_and_clear().await.is_ok() { keys::LEFT } else { keys::SAVE_FAILED };
	/// ```
	async fn leave_and_clear(&mut self) -> Result<(), DbError> {
		let guild = self.guild;
		let clear = self.write(move |c| store::clear_session(c, guild));
		let result = self.leave_while(clear).await;
		if let Err(error) = &result {
			tracing::error!(guild = guild.get(), %error, "退出の後にキューと再生状態を消せません");
		}
		result
	}

	/// 今の曲をキューの先頭へ戻し、`playback_state` を消してから、切断して Idle に戻る。キューは残す。
	///
	/// - 取得の不調や YouTube の利用制限で再生を止めるとき、回復の再接続に失敗したときに使う。利用者は `?p` でキューの先頭から再開できる
	/// - 戻すのは今の曲だけで、位置は残さない (次の再生は先頭から)
	/// - 書き込みと切断は並行して行う
	/// - DB の書き込みに失敗したらログに残してエラーを返す (切断と Idle への遷移は済ませる)
	///
	/// # 戻り値
	/// 曲を戻して `playback_state` を消せたら `Ok(())`
	///
	/// # エラー
	/// 書き込みの失敗 (やり直しても失敗したとき)。呼び出し側は案内の代わりに `error.save_failed` を送る
	///
	/// # 呼び出し例
	/// ```ignore
	/// let key = if self.leave_keeping_queue().await.is_ok() { keys::REJOIN_FAILED } else { keys::SAVE_FAILED };
	/// ```
	async fn leave_keeping_queue(&mut self) -> Result<(), DbError> {
		let guild = self.guild;
		let item = self.current.as_ref().map(|current| current.item.clone());
		let requeue = self.write(move |c| store::requeue_current(c, guild, item.as_ref()));
		let result = self.leave_while(requeue).await;
		if let Err(error) = &result {
			tracing::error!(guild = guild.get(), %error, "今の曲をキューへ戻せません");
		}
		result
	}

	/// 音声セッションを切断する。失敗とタイムアウトはログに残すだけ。
	///
	/// - 上限は `VoiceLimits::disconnect` (バックエンドの Call の停止と削除の上限の合計より長い)
	///
	/// # 引数
	/// - `session`: 切断するセッション
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.disconnect_session(session).await;
	/// ```
	async fn disconnect_session(&mut self, session: Box<dyn VoiceSession>) {
		let limit = self.voice_limits().disconnect();
		disconnect_within(self.guild, limit, session).await;
	}

	/// 準備済みの曲をバックエンドから捨てる。失敗とタイムアウトはログに残すだけ。
	///
	/// # 引数
	/// - `track`: `preload` で得た識別子
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.drop_preloaded(track).await;
	/// ```
	async fn drop_preloaded(&mut self, track: TrackId) {
		if self.voice.is_none() {
			return;
		}
		if let Err(error) = self.call_voice(|voice| voice.drop_preloaded(track)).await {
			tracing::warn!(guild = self.guild.get(), %error, "準備済みの曲を捨てられません");
		}
	}

	/// 今の曲の再生を止める (準備済みの曲は残る)。失敗とタイムアウトはログに残すだけ。
	///
	/// - 止めた曲の終了のイベントが後で届いても、今の曲を差し替えてあれば無視される
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.stop_playback().await;
	/// ```
	async fn stop_playback(&mut self) {
		if self.voice.is_none() {
			return;
		}
		if let Err(error) = self.call_voice(|voice| voice.stop()).await {
			tracing::warn!(guild = self.guild.get(), %error, "再生を止められません");
		}
	}

	/// セッションの状態を捨てて Idle に戻る。起動中の処理も止める。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.reset_to_idle();
	/// ```
	fn reset_to_idle(&mut self) {
		self.state = PlayerState::Idle;
		self.channels = None;
		self.set_current(None);
		self.played_in_session = false;
		self.slow = None;
		self.alone = None;
		self.pending_lookups = 0;
		self.settings = None;
		self.prefetch.clear();
		self.sup.end_session();
		self.save_at = None;
		self.pending_restore = None;
		self.startup = None;
		self.linger = None;
		self.preparing_in = None;
		self.first_audio_from = None;
		self.web_connect = false;
		self.abort_session_tasks();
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

	/// 今の曲を差し替え、世代を 1 つ進める。
	///
	/// # 引数
	/// - `item`: 次の曲。None なら今の曲を無しにする
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.set_current(Some(item));
	/// ```
	fn set_current(&mut self, item: Option<NewQueueItem>) {
		// 前の曲の解決のやり直しの待ちは捨てる
		let generation = self.advance_generation(RetryWait::Discard);
		self.abort_stale_resolves(item.as_ref().map(|item| &item.key));
		self.played_in_session |= item.is_some();
		self.current = item.map(|item| CurrentTrack::new(item, generation));
	}

	/// 曲の世代を 1 つ進める。世代を進める処理はすべてここを通す。
	///
	/// - 古い世代の解決結果、前の再生の終了・失敗のイベントは、以後の照合で捨てられる
	/// - `rate_limited` の解決のやり直しの待ち (`retry_at`) は `retry` に従って捨てるか、新しい世代へ移す
	/// - 今の曲の世代は呼び出し側が書き換える (`CurrentTrack::new` か `CurrentTrack::restart`)
	///
	/// # 引数
	/// - `retry`: 解決のやり直しの待ちの扱い
	///
	/// # 戻り値
	/// 新しい世代
	///
	/// # 呼び出し例
	/// ```ignore
	/// let generation = self.advance_generation(RetryWait::Discard);
	/// ```
	fn advance_generation(&mut self, retry: RetryWait) -> u64 {
		self.generation += 1;
		let generation = self.generation;
		self.sup.retry_at = match retry {
			RetryWait::Discard => None,
			RetryWait::Carry => self.sup.retry_at.map(|(at, _)| (at, generation)),
		};
		generation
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

	/// `?p` の問い合わせの失敗 (キューへ入らなかった) を通知する。
	///
	/// - 今の曲が無ければ (セッションの最初の曲の準備の失敗)、準備の結果として準備中のメッセージを置き換える
	/// - 今の曲があれば (再生中や準備中に別の `?p` が失敗した)、置き換えずに新しく送る
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.notify_lookup(context.text_channel, plain(keys::LOOKUP_FAILED));
	/// ```
	fn notify_lookup(&mut self, channel: ChannelId, notice: Notice) {
		self.send_notice(channel, notice, self.current.is_none());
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

/// 確認が断った参加の結果を使わずに切断する。待たずに返す。
///
/// - 参加が終わっていれば (`joined`)、その接続を別タスクで切断する
/// - まだなら (`joined` が None)、残りの参加 (`joining`) の終わりを別タスクで待ち、接続できていたら切断する
///   (Songbird の参加は future を捨てても続くため、捨てずに最後まで待つ)
///
/// # 引数
/// - `guild`: ログに出すギルド
/// - `limit`: 切断の上限時間 (`VoiceLimits::disconnect`)
/// - `joined`: 終わった参加の結果。まだなら None
/// - `joining`: 参加の future (`joined` があれば使わない)
///
/// # 呼び出し例
/// ```ignore
/// abandon_join(guild, disconnect_limit, joined, joining);
/// ```
fn abandon_join(
	guild: GuildId,
	limit: Duration,
	joined: Option<Result<Box<dyn VoiceSession>, AudioError>>,
	joining: VoiceCall<'static, Box<dyn VoiceSession>>,
) {
	tokio::spawn(async move {
		let joined = match joined {
			Some(joined) => joined,
			None => joining.await,
		};
		if let Ok(voice) = joined {
			tracing::debug!(guild = guild.get(), "確認が断った参加の接続を切断します");
			disconnect_within(guild, limit, voice).await;
		}
	});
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

/// 再生の要求を作る。ライブ配信と https 以外の配信、`force_pipe` の指定は PipeInput で再生する。
///
/// # 引数
/// - `stream`: 解決済みのストリーム
/// - `volume`: 音量 (1.0 が等倍)
/// - `start_at`: 再生を始める位置
/// - `force_pipe`: 配信の種類によらず PipeInput で再生するか (曲の失敗の 2 回目)
/// - `paused`: 一時停止のまま載せるか (一時停止中の曲の作り直し、一時停止の状態での復元)
///
/// # 戻り値
/// 再生の要求
///
/// # 呼び出し例
/// ```ignore
/// voice.play(play_request(stream, settings.volume, Duration::ZERO, false, false)).await?;
/// ```
fn play_request(
	stream: ResolvedStream,
	volume: f32,
	start_at: Duration,
	force_pipe: bool,
	paused: bool,
) -> PlayRequest {
	let use_pipe = force_pipe || stream.uses_pipe();
	PlayRequest {
		key: stream.key.clone(),
		stream: Some(stream),
		start_at,
		volume,
		use_pipe,
		paused,
	}
}

/// `?p` の引数の種類から、問い合わせの種類 (失敗の文言の選び方) を決める。
///
/// - 短縮リンクと、問い合わせない引数 (`Unsupported` など) は動画として扱う
///
/// # 引数
/// - `query`: 分類済みの引数
///
/// # 戻り値
/// 問い合わせの種類
///
/// # 呼び出し例
/// ```ignore
/// let kind = lookup_kind(&query);
/// ```
fn lookup_kind(query: &Query) -> LookupKind {
	match query {
		Query::Search(_) => LookupKind::Search,
		Query::Playlist(_) => LookupKind::Playlist,
		Query::Track(_)
		| Query::Unsupported
		| Query::SoundCloudUnsupported
		| Query::NiconicoUnsupported
		| Query::SoundCloudShortLink(_)
		| Query::Empty => LookupKind::Video,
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

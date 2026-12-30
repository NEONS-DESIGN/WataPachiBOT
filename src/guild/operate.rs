//! 管理画面からの操作と、状態の読み取り。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 操作はコマンドと同じ処理 (`commands.rs`) を通し、返事の宛先 (`Reply`) だけを分ける
//! - 画面の操作では「Bot と同じボイスチャンネルに居ること」を求めない
//! - 成功はセッションのテキストチャンネルにも知らせる。受け付ける前に断った操作は画面にだけ返す
//! - 時間のかかる操作 (参加、再参加、移動) は `Accepted` を先に返し、終わりの結果を `last_result` に残す。
//!   この結果は成否によらず Discord にも知らせる
//! - 状態の読み取り (`snapshot`) は音声に問い合わせず、待たない
//! - 呼び出し: `self.on_operate(operation, reply).await`

use tokio::sync::oneshot;
use tokio::time::Instant;

use super::supervise::Trigger;
use super::GuildActor;
use crate::db::{now_secs, playback, queue};
use crate::domain::ChannelId;
use crate::guild::message::{
	GuildSnapshot, LateResult, OpOutcome, OpResult, Operation, TrackSnapshot,
};
use crate::guild::notices::{denial_notice, keys, plain, with_args};
use crate::guild::notifier::Notice;
use crate::guild::state::{PlayerState, SessionChannels};
use crate::guild::voice_call::{check_access, AccessPurpose};

/// 画面だけに出す結果のキー。Discord の文面の表には無い。
pub mod web_keys {
	/// 時間のかかる操作を受け付けた
	pub const ACCEPTED: &str = "web.accepted";
	/// 参加して、キューの先頭の準備を始めた
	pub const JOINED: &str = "web.joined";
	/// 既に接続している (接続の途中を含む)
	pub const ALREADY_CONNECTED: &str = "web.already_connected";
	/// 指定の曲がキューに無い
	pub const TRACK_GONE: &str = "web.track_gone";
}

/// 操作の返事の宛先。
pub(super) enum Reply {
	/// コマンドを受けたテキストチャンネル
	Discord(ChannelId),
	/// 管理画面
	Web {
		/// 画面への返事の送り口。`Accepted` を返した後は None
		slot: Option<oneshot::Sender<OpResult>>,
		/// 操作を受けたときのセッションのテキストチャンネル
		channel: Option<ChannelId>,
	},
}

impl GuildActor {
	/// 操作の結果を返す。
	///
	/// - コマンドなら、受けたチャンネルへ通知する
	/// - 画面なら画面へ返し、成功だけをセッションのチャンネルにも通知する
	/// - 画面へ `Accepted` を返した後なら `last_result` に残し、成否によらず通知する
	///
	/// # 引数
	/// - `reply`: 返事の宛先
	/// - `ok`: 操作が成功したか
	/// - `notice`: 結果の通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.respond(&mut reply, true, plain(keys::PAUSED));
	/// ```
	pub(super) fn respond(&mut self, reply: &mut Reply, ok: bool, notice: Notice) {
		self.respond_with(reply, ok, notice, false);
	}

	/// `respond` と同じ。準備中のメッセージがあれば、この結果で置き換える (`notify_outcome` と同じ扱い)。
	///
	/// # 引数
	/// - `reply`: 返事の宛先
	/// - `ok`: 操作が成功したか
	/// - `notice`: 結果の通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.respond_outcome(&mut reply, true, plain(keys::LEFT));
	/// ```
	pub(super) fn respond_outcome(&mut self, reply: &mut Reply, ok: bool, notice: Notice) {
		self.respond_with(reply, ok, notice, true);
	}

	/// `respond` と `respond_outcome` の本体。
	fn respond_with(&mut self, reply: &mut Reply, ok: bool, notice: Notice, replaces: bool) {
		let channel = match reply {
			Reply::Discord(channel) => Some(*channel),
			Reply::Web { slot, channel } => match slot.take() {
				Some(slot) => {
					let outcome = if ok {
						OpOutcome::Done
					} else {
						OpOutcome::Rejected
					};
					// 画面が待つのをやめていれば捨てる
					let _ = slot.send(OpResult {
						outcome,
						notice: notice.clone(),
					});
					channel.filter(|_| ok)
				}
				None => {
					self.record_late(ok, notice.clone());
					*channel
				}
			},
		};
		if let Some(channel) = channel {
			self.send_notice(channel, notice, replaces);
		}
	}

	/// 時間のかかる操作を受け付けたことを画面へ返す。以後の `respond` は遅れて届く結果になる。
	///
	/// - コマンドへの返事、または既に返した後なら何もしない
	///
	/// # 引数
	/// - `reply`: 返事の宛先
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.accept(&mut reply);
	/// ```
	pub(super) fn accept(&mut self, reply: &mut Reply) {
		if let Reply::Web { slot, .. } = reply {
			if let Some(slot) = slot.take() {
				let _ = slot.send(OpResult {
					outcome: OpOutcome::Accepted,
					notice: plain(web_keys::ACCEPTED),
				});
			}
		}
	}

	/// 遅れて届いた操作の結果を残す。
	///
	/// # 引数
	/// - `ok`: 成功したか
	/// - `notice`: 結果の通知
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.record_late(false, notice.clone());
	/// ```
	pub(super) fn record_late(&mut self, ok: bool, notice: Notice) {
		self.last_result = Some(LateResult {
			at: now_secs(),
			ok,
			notice,
		});
	}

	/// 画面からの操作を行う。
	///
	/// - 回復中は、退出と再参加のほかを断る (コマンドと同じ)
	///
	/// # 引数
	/// - `operation`: 操作
	/// - `slot`: 画面への返事の送り口
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_operate(operation, reply).await;
	/// ```
	pub(super) async fn on_operate(
		&mut self,
		operation: Operation,
		slot: oneshot::Sender<OpResult>,
	) {
		tracing::info!(guild = self.guild.get(), ?operation, "管理画面からの操作");
		// 前の操作の結果を、新しい操作の後まで画面に残さない
		self.last_result = None;
		let mut reply = Reply::Web {
			slot: Some(slot),
			channel: self.channels.map(|channels| channels.text),
		};
		if self.state == PlayerState::Recovering && !matches!(operation, Operation::Leave { .. }) {
			self.respond(&mut reply, false, plain(keys::RECOVERING));
			return;
		}
		match operation {
			Operation::Pause => self.on_pause(reply).await,
			Operation::Resume => self.on_resume(reply).await,
			Operation::Skip => self.on_skip(reply).await,
			Operation::SetVolume { percent } => self.on_set_volume(percent, reply).await,
			Operation::ToggleLoop => self.on_toggle_loop(reply).await,
			Operation::Shuffle => self.on_shuffle(reply).await,
			Operation::ClearQueue => {
				self.on_clear(crate::guild::message::ClearRange::All, reply)
					.await;
			}
			Operation::RemoveTrack { id } => self.on_remove_track(id, reply).await,
			Operation::Move { voice } => self.on_move(Some(voice), reply).await,
			Operation::Leave { keep_queue: false } => self.on_leave(reply).await,
			Operation::Leave { keep_queue: true } => self.on_leave_keeping(reply).await,
			Operation::Rejoin => self.on_web_rejoin(reply).await,
			Operation::Join { voice, text } => {
				self.on_web_join(SessionChannels { voice, text }, reply)
					.await;
			}
		}
	}

	/// キューの 1 曲を行の ID で消す。
	///
	/// - 画面を開いた後に曲が進んでいても、表示と違う曲を消さない
	///
	/// # 引数
	/// - `id`: `queue_items` の行の ID
	/// - `reply`: 返事の宛先
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_remove_track(id, reply).await;
	/// ```
	async fn on_remove_track(&mut self, id: i64, mut reply: Reply) {
		let guild = self.guild;
		match self.write(move |c| queue::remove_by_id(c, guild, id)).await {
			Ok(true) => {
				let notice = with_args(keys::CLEARED, [(keys::ARG_COUNT, 1.to_string())]);
				self.respond(&mut reply, true, notice);
				self.kick_prefetch().await;
			}
			Ok(false) => self.respond(&mut reply, false, plain(web_keys::TRACK_GONE)),
			Err(error) => {
				tracing::error!(guild = guild.get(), %error, "キューの曲を消せません");
				self.respond(&mut reply, false, plain(keys::SAVE_FAILED));
			}
		}
	}

	/// 今の曲をキューの先頭へ戻し、キューを残して退出する。
	///
	/// # 引数
	/// - `reply`: 返事の宛先
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_leave_keeping(reply).await;
	/// ```
	async fn on_leave_keeping(&mut self, mut reply: Reply) {
		if self.state == PlayerState::Idle {
			self.respond(&mut reply, false, plain(keys::NOT_CONNECTED));
			return;
		}
		let kept = self.leave_keeping_queue().await.is_ok();
		let key = if kept { keys::LEFT } else { keys::SAVE_FAILED };
		self.respond_outcome(&mut reply, kept, plain(key));
	}

	/// 入り直して続きから再生する (`?rejoin` と同じ)。結果は `last_result` に残る。
	///
	/// # 引数
	/// - `reply`: 返事の宛先
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_web_rejoin(reply).await;
	/// ```
	async fn on_web_rejoin(&mut self, mut reply: Reply) {
		let Some(channels) = self.channels.filter(|_| self.voice.is_some()) else {
			self.respond(&mut reply, false, plain(keys::NOT_CONNECTED));
			return;
		};
		self.accept(&mut reply);
		self.web_connect = true;
		self.begin_recovery(Trigger::Manual(channels.text)).await;
	}

	/// 残っているキューを流すために参加する。結果は `last_result` に残る。
	///
	/// - 未接続のときだけ受け付ける。キューに曲が無ければ断る
	/// - 権限と満員を先に確かめ、断るなら理由を返す
	/// - 接続に失敗しても、キューは残す (`web_connect` の印で見分ける)
	///
	/// # 引数
	/// - `channels`: 参加するボイスチャンネルと、通知先のテキストチャンネル
	/// - `reply`: 返事の宛先
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_web_join(SessionChannels { voice, text }, reply).await;
	/// ```
	async fn on_web_join(&mut self, channels: SessionChannels, mut reply: Reply) {
		if self.state != PlayerState::Idle {
			self.respond(&mut reply, false, plain(web_keys::ALREADY_CONNECTED));
			return;
		}
		let guild = self.guild;
		// 前のセッションで戻せなかった曲 (`playback_state` の行) も、最初の取り出しでキューへ戻る
		let waiting = self
			.deps
			.db
			.reader
			.read(move |c| Ok(queue::count(c, guild)? > 0 || playback::load(c, guild)?.is_some()))
			.await;
		match waiting {
			Ok(true) => {}
			Ok(false) => {
				self.respond(&mut reply, false, plain(keys::QUEUE_EMPTY));
				return;
			}
			Err(error) => {
				tracing::error!(guild = guild.get(), %error, "キューの件数を読めません");
				self.respond(&mut reply, false, plain(keys::SAVE_FAILED));
				return;
			}
		}
		let access = self.deps.access.clone();
		let limit = self.voice_limits().access();
		if let Some(denial) = check_access(
			access.as_ref(),
			limit,
			guild,
			channels.voice,
			AccessPurpose::Join,
		)
		.await
		{
			self.respond(&mut reply, false, denial_notice(&denial, channels.voice));
			return;
		}
		self.accept(&mut reply);
		self.web_connect = true;
		self.begin_session(channels);
	}

	/// 今の状態を写す。音声には問い合わせず、位置は見積もりを使う。
	///
	/// # 戻り値
	/// 画面に出す状態
	///
	/// # 呼び出し例
	/// ```ignore
	/// let _ = reply.send(self.snapshot());
	/// ```
	pub(super) fn snapshot(&self) -> GuildSnapshot {
		let track = self.current.as_ref().map(|current| TrackSnapshot {
			key: current.item.key.clone(),
			title: current.item.title.clone(),
			duration_s: current.item.duration_s,
			position: if current.is_preparing() {
				current.start_at
			} else {
				current.clock.position(Instant::now())
			},
			started: !current.is_preparing(),
		});
		GuildSnapshot {
			state: self.state,
			voice: self.channels.map(|channels| channels.voice),
			listeners: self.listeners,
			lingering: self.linger.is_some(),
			track,
			last_result: self.last_result.clone(),
		}
	}
}

//! GuildActor が起動する処理 (問い合わせ、接続、解決、先読み) の管理。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 処理は `JoinSet` で起動し、種類 (`TaskKind`) と止めるためのハンドルを持つ。panic したら、送るはずだった
//!   失敗のメッセージを代わりに処理する
//! - 退出では接続以外を止め、曲の差し替えでは前の曲の解決を止める
//! - 呼び出し: `self.spawn_task(TaskKind::Connect(session), async move { ... });`

use std::future::Future;
use std::sync::atomic::Ordering;

use tokio::sync::mpsc;
use tokio::task::{Id, JoinError};

use super::GuildActor;
use crate::audio::backend::AudioError;
use crate::domain::{ResolveError, TrackKey};
use crate::guild::message::{CommandContext, GuildMessage, LookupKind, VoiceLink};
use crate::guild::voice_call::with_timeout;

/// 起動した処理の種類。処理が panic したとき、代わりに失敗のメッセージを作るために持つ。
/// - `session` は処理を起動したときのセッションの番号
pub(super) enum TaskKind {
	Lookup {
		session: u64,
		context: CommandContext,
		kind: LookupKind,
	},
	Connect(u64),
	Resolve {
		generation: u64,
		key: TrackKey,
	},
	Prefetch {
		session: u64,
		key: TrackKey,
	},
}

impl TaskKind {
	/// 処理が結果を返さずに終わったときの、失敗のメッセージを作る。
	///
	/// - 解決の失敗は `Unavailable`、接続の失敗は `Failed` として扱う
	///
	/// # 戻り値
	/// 処理が送るはずだったメッセージの、失敗の形
	///
	/// # 呼び出し例
	/// ```ignore
	/// let message = kind.into_failure();
	/// ```
	fn into_failure(self) -> GuildMessage {
		match self {
			Self::Lookup {
				session,
				context,
				kind,
			} => GuildMessage::QueryResolved {
				session,
				context,
				kind,
				result: Err(ResolveError::Unavailable),
			},
			Self::Connect(session) => GuildMessage::Connected {
				session,
				result: Err(AudioError::Failed(
					"接続の処理が異常終了しました".to_owned(),
				)),
			},
			Self::Resolve { generation, key } => GuildMessage::Resolved {
				generation,
				key,
				result: Err(ResolveError::Unavailable),
			},
			Self::Prefetch { session, key } => GuildMessage::Prefetched {
				session,
				key,
				result: Err(ResolveError::Unavailable),
			},
		}
	}
}

impl GuildActor {
	/// 起動中の処理のうち、接続以外を止める。
	///
	/// - 接続は止めない。Songbird の参加は future を捨てても続くため、止めると Bot がチャンネルに残る。
	///   遅れて届いた接続は `on_connected` が古い接続として切断する
	/// - 代わりに接続の取り消しの印を立て、まだ参加を始めていない接続 (回復の切断の途中など) は始めさせない
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.abort_session_tasks();
	/// ```
	pub(super) fn abort_session_tasks(&mut self) {
		self.connect_cancel.store(true, Ordering::Release);
		for (kind, handle) in self.task_kinds.values() {
			if !matches!(kind, TaskKind::Connect(_)) {
				handle.abort();
			}
		}
	}

	/// 起動した処理の終了を受ける。panic したなら、送るはずだった失敗のメッセージを代わりに処理する。
	///
	/// # 引数
	/// - `joined`: `JoinSet` から受け取った結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_task_joined(joined).await;
	/// ```
	pub(super) async fn on_task_joined(&mut self, joined: Result<(Id, ()), JoinError>) {
		let error = match joined {
			Ok((id, ())) => {
				self.task_kinds.remove(&id);
				return;
			}
			Err(error) => error,
		};
		let kind = self.task_kinds.remove(&error.id()).map(|(kind, _)| kind);
		if error.is_cancelled() {
			return;
		}
		tracing::error!(guild = self.guild.get(), %error, "アクターが起動した処理が異常終了しました");
		if let Some(kind) = kind {
			// 失敗のメッセージは Shutdown ではないので、常に処理を続ける
			let _ = self.handle(kind.into_failure()).await;
		}
	}

	/// 処理を別タスクで起動する。処理の戻り値のメッセージを自分のメールボックスへ送る。
	///
	/// - アクターが終了していて送れず、それが成功した接続なら、その場で切断する (Bot をチャンネルに残さない)
	///
	/// # 引数
	/// - `kind`: 処理の種類 (panic したときの代わりのメッセージを作るため)
	/// - `work`: 処理の本体
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_task(TaskKind::Connect(session), async move { ... });
	/// ```
	pub(super) fn spawn_task(
		&mut self,
		kind: TaskKind,
		work: impl Future<Output = GuildMessage> + Send + 'static,
	) {
		let tx = self.tx.clone();
		let guild = self.guild;
		let disconnect_limit = self.voice_limits().disconnect();
		let handle = self.tasks.spawn(async move {
			let message = work.await;
			let Err(mpsc::error::SendError(message)) = tx.send(message).await else {
				return;
			};
			tracing::debug!(
				guild = guild.get(),
				"アクターが終了していたため結果を捨てます"
			);
			if let GuildMessage::Connected {
				result: Ok(VoiceLink(voice)),
				..
			} = message
			{
				if let Err(error) = with_timeout(disconnect_limit, voice.disconnect()).await {
					tracing::warn!(guild = guild.get(), %error, "捨てた接続を切断できません");
				}
			}
		});
		self.task_kinds.insert(handle.id(), (kind, handle));
	}

	/// 前の曲の解決のタスクを止める。新しい今の曲と同じ動画のものは残す。
	///
	/// - 結果は世代の照合で捨てられるが、プールの待ち行列に残ると新しい今の曲の解決がその後ろに並ぶ。
	///   止めると待ち行列から外れる (ワーカーが処理を始めていれば、その処理は続く)
	/// - 同じ動画 (`?replay` や曲の作り直し) の解決は、結果がキャッシュに入り新しい解決に使えるため止めない
	///
	/// # 引数
	/// - `keep`: 新しい今の曲の動画。None なら今の曲が無くなる
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.abort_stale_resolves(Some(&item.key));
	/// ```
	pub(super) fn abort_stale_resolves(&mut self, keep: Option<&TrackKey>) {
		for (kind, handle) in self.task_kinds.values() {
			if let TaskKind::Resolve { key, .. } = kind {
				if Some(key) != keep {
					handle.abort();
				}
			}
		}
	}

	/// キューの先頭の並びから外れた曲の先読みの解決を止める。
	///
	/// - 先行の解決 (接続を待つ間の、すぐ再生する曲の解決) は同じ種類の処理だが、止めない
	/// - 今の曲になった曲 (`?skip` で先読み中の曲が今の曲になった) も止めない。今の曲は先読みの結果が届けば
	///   その結果で始まる (`on_prefetched`)。止めると、今の曲の解決がワーカーの待ち行列の後ろから始まり直す
	/// - 止めた処理の結果は届かない (`on_task_joined` は取り消しを無視する)。ワーカーの待ち行列からも外れる
	///
	/// # 引数
	/// - `stale`: 並びから外れた曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(key) = plan.abandoned { self.abort_prefetch(&key); }
	/// ```
	pub(super) fn abort_prefetch(&mut self, stale: &TrackKey) {
		let current = self.current.as_ref().map(|current| &current.item.key);
		if self.prefetch.is_early(stale) || current == Some(stale) {
			return;
		}
		for (kind, handle) in self.task_kinds.values() {
			if let TaskKind::Prefetch { key, .. } = kind {
				if key == stale {
					handle.abort();
				}
			}
		}
	}
}

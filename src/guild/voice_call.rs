//! アクターの音声の呼び出しの補助。アクターを借りないため、別タスクや登録簿からも使える。
//! - `with_timeout` が音声の呼び出しを上限時間で打ち切る (時間切れは `AudioError::Timeout`)
//! - `disconnect_within` が上限時間付きの切断 (失敗はログに残すだけ)
//! - `check_access` が参加と移動の前の確認 (権限と満員)
//! - 呼び出し: `with_timeout(limit, voice.play(request)).await`

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::audio::access::{AccessVerdict, Denial, VoiceAccess};
use crate::audio::backend::{AudioError, VoiceSession};
use crate::domain::{ChannelId, GuildId};

/// `VoiceSession` のメソッドが返す future (async_trait の形)。
pub(super) type VoiceCall<'a, T> = Pin<Box<dyn Future<Output = Result<T, AudioError>> + Send + 'a>>;

/// 音声の呼び出しを上限時間で打ち切る。
///
/// # 引数
/// - `limit`: 上限時間
/// - `call`: 呼び出し
///
/// # 戻り値
/// 呼び出しの結果
///
/// # エラー
/// 呼び出しのエラー。時間切れなら `AudioError::Timeout`
///
/// # 呼び出し例
/// ```ignore
/// let track = with_timeout(limit, voice.play(request)).await?;
/// ```
pub(super) async fn with_timeout<T>(
	limit: Duration,
	call: impl Future<Output = Result<T, AudioError>>,
) -> Result<T, AudioError> {
	tokio::time::timeout(limit, call)
		.await
		.unwrap_or(Err(AudioError::Timeout))
}

/// 音声セッションを上限時間で打ち切って切断する。失敗とタイムアウトはログに残すだけ。
///
/// - アクターの外 (別タスク) でも使えるよう、アクターを借りない
///
/// # 引数
/// - `guild`: ログに出すギルド
/// - `limit`: 上限時間 (`VoiceLimits::disconnect`)
/// - `session`: 切断するセッション
///
/// # 呼び出し例
/// ```ignore
/// tokio::spawn(disconnect_within(guild, limit, session));
/// ```
pub(super) async fn disconnect_within(
	guild: GuildId,
	limit: Duration,
	session: Box<dyn VoiceSession>,
) {
	if let Err(error) = with_timeout(limit, session.disconnect()).await {
		tracing::warn!(guild = guild.get(), %error, "切断に失敗しました");
	}
}

/// ボイスチャンネルの確認の目的。ログの文言を分けるために使う。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AccessPurpose {
	/// 参加 (`?p`、復元、回復の再接続)
	Join,
	/// 移動 (`?move`)
	Move,
}

impl AccessPurpose {
	/// 断るときのログの文言。
	///
	/// # 呼び出し例
	/// `tracing::warn!("{}", purpose.denied_log());`
	fn denied_log(self) -> &'static str {
		match self {
			Self::Join => "ボイスチャンネルに入れないため、参加しません",
			Self::Move => "移動先のボイスチャンネルに入れないため、移動しません",
		}
	}

	/// 確認が上限時間を過ぎたときのログの文言。
	///
	/// # 呼び出し例
	/// `tracing::warn!("{}", purpose.timed_out_log());`
	fn timed_out_log(self) -> &'static str {
		match self {
			Self::Join => "参加の前の確認が上限時間を過ぎたため、確かめずに参加します",
			Self::Move => "移動の前の確認が上限時間を過ぎたため、確かめずに移動します",
		}
	}
}

/// 参加と移動の前に、Bot がボイスチャンネルに入れるかを確かめる。
///
/// - 上限時間 (`VoiceLimits::access`) を過ぎたら、確かめられなかったものとして許す
/// - 断るときは WARN に理由を残す
/// - アクターの外 (別タスク) でも使えるよう、アクターを借りない
///
/// # 引数
/// - `access`: 確認役
/// - `limit`: 上限時間
/// - `guild`: ギルド
/// - `channel`: 入ろうとするボイスチャンネル
/// - `purpose`: 参加か移動か (ログの文言に使う)
///
/// # 戻り値
/// 断る理由。入ってよい、または確かめられなければ None
///
/// # 呼び出し例
/// ```ignore
/// if let Some(denial) = check_access(access.as_ref(), limit, guild, channel, AccessPurpose::Join).await { /* 断る */ }
/// ```
pub(super) async fn check_access(
	access: &dyn VoiceAccess,
	limit: Duration,
	guild: GuildId,
	channel: ChannelId,
	purpose: AccessPurpose,
) -> Option<Denial> {
	match tokio::time::timeout(limit, access.check(guild, channel)).await {
		Ok(AccessVerdict::Denied(denial)) => {
			tracing::warn!(
				guild = guild.get(),
				channel = channel.get(),
				%denial,
				"{}",
				purpose.denied_log()
			);
			Some(denial)
		}
		Ok(AccessVerdict::Allowed | AccessVerdict::Unknown) => None,
		Err(_) => {
			tracing::warn!(
				guild = guild.get(),
				channel = channel.get(),
				"{}",
				purpose.timed_out_log()
			);
			None
		}
	}
}

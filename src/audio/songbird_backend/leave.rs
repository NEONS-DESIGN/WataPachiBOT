//! 退出の知らせ (Bot の VoiceStateUpdate でチャンネルが無いもの) を待つ。
//!
//! - Songbird の `remove` は退出を Gateway へ送るとすぐ戻る。Discord の退出の知らせは後から届く
//! - 知らせが新しい参加の途中に届くと、Songbird は管理者に切断されたものとして参加を取り消す
//!   (`Call::update_state` がチャンネル無しで `leave_local` を呼び、参加は `JoinError::Dropped` になる)
//! - 切断の前に `mark_leaving` で待ちの印を付け、Gateway の受信が `observe` で知らせを渡す。
//!   参加の前に `wait_left` で知らせを待つ。待ちには上限を付け、過ぎたら待たずに参加する
//! - `observe` は Songbird へのイベントの反映 (`Songbird::process`) の後に呼ぶ。
//!   待ちが解けた時点で、知らせが Songbird に反映済みであるように
//!
//! 呼び出し方:
//! ```ignore
//! let leaves = Arc::new(LeaveWatch::new(bot_id));
//! leaves.mark_leaving(guild);               // 切断の前
//! leaves.observe(guild, user, channel);     // Gateway の受信のたびに (Songbird::process の後)
//! leaves.wait_left(guild, limit).await;     // 参加の前
//! ```

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::domain::{ChannelId, GuildId, UserId};

/// 退出の知らせを待った結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaveWait {
	/// 待つものが無かった (退出を送っていない、または知らせが届き済み)
	NotPending,
	/// 待っている間に知らせが届いた
	Confirmed {
		/// 待った時間
		waited: Duration,
	},
	/// 上限までに知らせが届かなかった (待ちの印は外す)
	TimedOut,
}

/// サーバーごとの退出の待ちの印。
#[derive(Debug)]
pub struct LeaveWatch {
	/// この Bot のユーザー。None なら印を付けない (待たない)
	bot: Option<UserId>,
	/// サーバーごとの「知らせを待っている」の印
	guilds: Mutex<HashMap<GuildId, watch::Sender<bool>>>,
}

impl LeaveWatch {
	/// この Bot の退出の知らせを見張る。
	///
	/// # 引数
	/// - `bot`: この Bot のユーザー
	///
	/// # 例
	/// `let leaves = LeaveWatch::new(bot_id);`
	pub fn new(bot: UserId) -> LeaveWatch {
		LeaveWatch {
			bot: Some(bot),
			guilds: Mutex::new(HashMap::new()),
		}
	}

	/// 何も待たない見張り。Gateway の無い試験や、単独の Call のセッションに使う。
	///
	/// # 例
	/// `let leaves = LeaveWatch::disabled();`
	pub fn disabled() -> LeaveWatch {
		LeaveWatch {
			bot: None,
			guilds: Mutex::new(HashMap::new()),
		}
	}

	/// 退出を送る前に、知らせの待ちの印を付ける。
	///
	/// - `disabled` なら何もしない
	///
	/// # 引数
	/// - `guild`: 退出するサーバー
	///
	/// # 例
	/// `leaves.mark_leaving(guild);`
	pub fn mark_leaving(&self, guild: GuildId) {
		if self.bot.is_none() {
			return;
		}
		self.guilds()
			.entry(guild)
			.or_insert_with(|| watch::Sender::new(false))
			.send_replace(true);
	}

	/// Gateway で受けた VoiceStateUpdate を渡す。この Bot がどこにも居なくなった知らせなら印を外す。
	///
	/// - ほかの利用者の知らせと、チャンネルのある知らせ (参加・移動) は無視する
	/// - 印が無くても、届いた知らせは印を外した状態として残す (管理者による切断など)
	///
	/// # 引数
	/// - `guild`: サーバー
	/// - `user`: 状態が変わった利用者
	/// - `channel`: 今のボイスチャンネル (居なければ None)
	///
	/// # 例
	/// `leaves.observe(guild, update.user_id, update.channel_id);`
	pub fn observe(&self, guild: GuildId, user: UserId, channel: Option<ChannelId>) {
		if self.bot != Some(user) || channel.is_some() {
			return;
		}
		if let Some(pending) = self.guilds().get(&guild) {
			pending.send_replace(false);
		}
	}

	/// 退出の知らせを、印があれば上限まで待つ。
	///
	/// - 印が無ければすぐ `NotPending` を返す
	/// - 上限を過ぎたら印を外して `TimedOut` を返す (退出が Discord に届いていない場合など。
	///   次の参加で同じ待ちを繰り返さないように)
	///
	/// # 引数
	/// - `guild`: 参加するサーバー
	/// - `limit`: 待つ上限
	///
	/// # 戻り値
	/// 待った結果
	///
	/// # 例
	/// `let waited = leaves.wait_left(guild, limits.leave_confirm()).await;`
	pub async fn wait_left(&self, guild: GuildId, limit: Duration) -> LeaveWait {
		let mut receiver = match self.guilds().get(&guild) {
			Some(pending) if *pending.borrow() => pending.subscribe(),
			_ => return LeaveWait::NotPending,
		};
		let started = Instant::now();
		// 送り手は self が持ち続けるため閉じない。閉じたら (false) 待つものが無い
		let waited = tokio::time::timeout(limit, async {
			receiver.wait_for(|pending| !*pending).await.is_ok()
		})
		.await;
		match waited {
			Ok(true) => LeaveWait::Confirmed {
				waited: started.elapsed(),
			},
			Ok(false) => LeaveWait::NotPending,
			Err(_) => {
				if let Some(pending) = self.guilds().get(&guild) {
					pending.send_replace(false);
				}
				LeaveWait::TimedOut
			}
		}
	}

	/// サーバーごとの印の錠を取る。毒された錠も中身を使う (印の書き換えは途中で壊れない)。
	///
	/// # 戻り値
	/// 印の表の錠
	///
	/// # 例
	/// `self.guilds().get(&guild)`
	fn guilds(&self) -> MutexGuard<'_, HashMap<GuildId, watch::Sender<bool>>> {
		self.guilds.lock().unwrap_or_else(PoisonError::into_inner)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const GUILD: GuildId = GuildId::new(1);
	const BOT: UserId = UserId::new(10);
	const OTHER: UserId = UserId::new(20);
	const CHANNEL: ChannelId = ChannelId::new(5);
	const LIMIT: Duration = Duration::from_secs(2);

	#[tokio::test]
	async fn not_pending_without_mark() {
		let leaves = LeaveWatch::new(BOT);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::NotPending);
	}

	#[tokio::test(start_paused = true)]
	async fn waits_until_bot_leaves() {
		let leaves = std::sync::Arc::new(LeaveWatch::new(BOT));
		leaves.mark_leaving(GUILD);
		let waiter = {
			let leaves = std::sync::Arc::clone(&leaves);
			tokio::spawn(async move { leaves.wait_left(GUILD, LIMIT).await })
		};
		tokio::time::sleep(Duration::from_millis(200)).await;
		// ほかの利用者の退出と、この Bot の参加の知らせでは解けない
		leaves.observe(GUILD, OTHER, None);
		leaves.observe(GUILD, BOT, Some(CHANNEL));
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert!(!waiter.is_finished());
		leaves.observe(GUILD, BOT, None);
		let result = waiter.await.unwrap();
		assert!(
			matches!(result, LeaveWait::Confirmed { waited } if waited >= Duration::from_millis(200))
		);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::NotPending);
	}

	#[tokio::test]
	async fn already_confirmed_does_not_wait() {
		let leaves = LeaveWatch::new(BOT);
		leaves.mark_leaving(GUILD);
		leaves.observe(GUILD, BOT, None);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::NotPending);
	}

	#[tokio::test(start_paused = true)]
	async fn times_out_and_clears_mark() {
		let leaves = LeaveWatch::new(BOT);
		leaves.mark_leaving(GUILD);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::TimedOut);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::NotPending);
	}

	#[tokio::test]
	async fn other_guild_is_not_affected() {
		let leaves = LeaveWatch::new(BOT);
		leaves.mark_leaving(GUILD);
		assert_eq!(
			leaves.wait_left(GuildId::new(2), LIMIT).await,
			LeaveWait::NotPending
		);
	}

	#[tokio::test]
	async fn disabled_never_waits() {
		let leaves = LeaveWatch::disabled();
		leaves.mark_leaving(GUILD);
		assert_eq!(leaves.wait_left(GUILD, LIMIT).await, LeaveWait::NotPending);
	}
}

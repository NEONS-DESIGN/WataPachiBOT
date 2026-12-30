//! サーバーごとの Call の持ち主の記録。
//! - 古いセッションの後始末が、新しいセッションの Call に触れないようにする
//!
//! 呼び出し方:
//! ```ignore
//! let serial = owners.claim(guild).await;
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::domain::GuildId;

/// 持ち主がいないことを表すセッションの通し番号。
pub(super) const NO_OWNER: u64 = 0;
/// サーバーごとの Call の持ち主 (セッションの通し番号) の記録。
///
/// - Songbird の Call はサーバーに 1 つで、同じサーバーのセッションはそれを共有する。
///   古いセッションの `disconnect` が新しいセッションの Call を止めたり消したりしないよう、
///   最後に接続を始めたセッションだけを持ち主とする
/// - サーバーごとに非同期のロックを持つ。持ち主の確認と Call の後始末をまとめて行うため
///
/// 呼び出し方:
/// ```ignore
/// let owners = CallOwners::default();
/// let serial = owners.claim(guild).await;
/// assert!(owners.is_owner(guild, serial).await);
/// ```
#[derive(Default)]
pub struct CallOwners {
	last_serial: AtomicU64,
	guilds: std::sync::Mutex<HashMap<GuildId, Arc<Mutex<u64>>>>,
}

impl CallOwners {
	/// サーバーの持ち主の欄を返す。無ければ作る。
	fn entry(&self, guild: GuildId) -> Arc<Mutex<u64>> {
		let mut guilds = self
			.guilds
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		Arc::clone(
			guilds
				.entry(guild)
				.or_insert_with(|| Arc::new(Mutex::new(NO_OWNER))),
		)
	}

	/// サーバーの持ち主の欄をロックする。後始末の間、新しい持ち主を待たせる。
	///
	/// # 例
	/// `let mut guard = owners.lock(guild).await; if *guard == serial { ... }`
	pub(super) async fn lock(&self, guild: GuildId) -> OwnedMutexGuard<u64> {
		self.entry(guild).lock_owned().await
	}

	/// 新しい通し番号を払い出し、サーバーの持ち主にする。接続を始めるときに呼ぶ。
	///
	/// - 前の持ち主の後始末 (`disconnect` の `remove`) が進行中なら、その終わりを待つ
	///
	/// # 戻り値
	/// このセッションの通し番号 (0 にはならない)
	///
	/// # 例
	/// `let serial = owners.claim(guild).await;`
	pub async fn claim(&self, guild: GuildId) -> u64 {
		let serial = self.last_serial.fetch_add(1, Ordering::SeqCst) + 1;
		*self.lock(guild).await = serial;
		serial
	}

	/// `serial` が今のサーバーの持ち主か。
	///
	/// # 例
	/// `if owners.is_owner(guild, serial).await { ... }`
	pub async fn is_owner(&self, guild: GuildId, serial: u64) -> bool {
		*self.lock(guild).await == serial
	}

	/// `serial` が持ち主なら手放す。持ち主でなければ何もしない。
	///
	/// # 戻り値
	/// 手放したら true
	///
	/// # 例
	/// `owners.release(guild, serial).await;`
	pub async fn release(&self, guild: GuildId, serial: u64) -> bool {
		let mut guard = self.lock(guild).await;
		let owned = *guard == serial;
		if owned {
			*guard = NO_OWNER;
		}
		owned
	}
}

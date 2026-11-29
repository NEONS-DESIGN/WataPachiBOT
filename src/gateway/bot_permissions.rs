//! この Bot の、チャンネルでの権限の取り出し。
//! - 役職は REST で取り直し、失敗したらキャッシュのものを使う
//!   (`GUILD_MEMBERS` の Intent を使わないため、キャッシュの Bot の役職は起動の後の変更で古くなりうる)
//! - 役職の権限とギルドの所有者はキャッシュから引く
//!
//! 呼び出し方:
//! ```ignore
//! let bot = BotPermissions::new(http, cache, bot_id, Duration::from_secs(3));
//! let perms = bot.in_channel(guild, ChannelType::GuildText, &overwrites).await?;
//! ```

use std::sync::Arc;
use std::time::Duration;

use twilight_cache_inmemory::DefaultInMemoryCache;
use twilight_http::Client;
use twilight_model::channel::permission_overwrite::PermissionOverwrite;
use twilight_model::channel::ChannelType;
use twilight_model::guild::Permissions;
use twilight_model::id::marker::RoleMarker;
use twilight_model::id::Id;

use super::cache_view::guild_permission_data;
use super::permissions::channel_permissions;
use crate::domain::{GuildId, UserId};

/// Bot の権限を確かめられない理由。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PermissionsUnknown {
	/// REST でもキャッシュでも Bot の役職が分からない
	#[error("Bot の役職が分からないため、権限を確かめません")]
	Roles,
	/// ギルドか `@everyone` の役職がキャッシュに無い
	#[error("ギルドの情報がキャッシュに無いため、権限を確かめません")]
	Guild,
	/// Bot の役職の一部がキャッシュに無い (その権限と上書きが計算に入らない)
	#[error("Bot の役職の一部がキャッシュに無いため、権限を確かめません (役職 {roles} 件、既知 {known} 件)")]
	PartialRoles { roles: usize, known: usize },
}

/// この Bot の、チャンネルでの権限を求める役。
#[derive(Clone)]
pub struct BotPermissions {
	http: Arc<Client>,
	cache: Arc<DefaultInMemoryCache>,
	bot_id: UserId,
	rest_timeout: Duration,
}

impl BotPermissions {
	/// 求める役を作る。
	///
	/// # 引数
	/// - `http`: Bot の役職を取り直す REST のクライアント
	/// - `cache`: 役職とギルドを引くキャッシュ
	/// - `bot_id`: この Bot のユーザー ID
	/// - `rest_timeout`: REST の上限時間
	///
	/// # 戻り値
	/// 求める役
	///
	/// # 呼び出し例
	/// ```ignore
	/// let bot = BotPermissions::new(http, cache, bot_id, Duration::from_secs(3));
	/// ```
	pub fn new(
		http: Arc<Client>,
		cache: Arc<DefaultInMemoryCache>,
		bot_id: UserId,
		rest_timeout: Duration,
	) -> Self {
		Self {
			http,
			cache,
			bot_id,
			rest_timeout,
		}
	}

	/// Bot の役職を取る。REST で取り直し、失敗したらキャッシュのものを使う。
	///
	/// - REST は `rest_timeout` で打ち切る。失敗と時間切れは WARN に残す
	///
	/// # 引数
	/// - `guild`: ギルド
	///
	/// # 戻り値
	/// Bot の役職 (`@everyone` を含まない)。REST でもキャッシュでも分からなければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// let roles = bot.roles(guild).await;
	/// ```
	pub async fn roles(&self, guild: GuildId) -> Option<Vec<Id<RoleMarker>>> {
		let request = async {
			let response = self
				.http
				.guild_member(guild, self.bot_id)
				.await
				.map_err(|error| error.to_string())?;
			response.model().await.map_err(|error| error.to_string())
		};
		match tokio::time::timeout(self.rest_timeout, request).await {
			Ok(Ok(member)) => return Some(member.roles),
			Ok(Err(error)) => tracing::warn!(
				guild = guild.get(),
				%error,
				"Bot の役職を取り直せないため、キャッシュの役職で確かめます"
			),
			Err(_) => tracing::warn!(
				guild = guild.get(),
				"Bot の役職の取り直しが上限時間を過ぎたため、キャッシュの役職で確かめます"
			),
		}
		self.cache
			.member(guild, self.bot_id)
			.map(|member| member.roles().to_vec())
	}

	/// チャンネルでの Bot の権限を求める。
	///
	/// # 引数
	/// - `guild`: ギルド
	/// - `kind`: チャンネルの種類 (スレッドなら親のもの)
	/// - `overwrites`: チャンネルの権限の上書き (スレッドなら親のもの)
	///
	/// # 戻り値
	/// 役職の権限にチャンネルの上書きを適用した権限
	///
	/// # エラー
	/// 役職かギルドが分からない、役職の一部がキャッシュに無いとき `PermissionsUnknown`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let perms = bot.in_channel(guild, info.kind, &info.overwrites).await?;
	/// ```
	pub async fn in_channel(
		&self,
		guild: GuildId,
		kind: ChannelType,
		overwrites: &[PermissionOverwrite],
	) -> Result<Permissions, PermissionsUnknown> {
		let roles = self.roles(guild).await.ok_or(PermissionsUnknown::Roles)?;
		let data =
			guild_permission_data(&self.cache, guild, &roles).ok_or(PermissionsUnknown::Guild)?;
		// キャッシュに無い役職は権限も上書きも計算に入らず、持つ権限を無いと見誤るため、確かめない
		if data.known_roles() != roles.len() {
			return Err(PermissionsUnknown::PartialRoles {
				roles: roles.len(),
				known: data.known_roles(),
			});
		}
		Ok(channel_permissions(
			&data.input(guild, self.bot_id),
			kind,
			overwrites,
		))
	}
}

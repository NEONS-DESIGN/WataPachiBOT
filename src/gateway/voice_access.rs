//! 参加の前のボイスチャンネルの確認 (`VoiceAccess`) の本番の実装と、その判定。
//! - `judge` と `count_occupants` は Discord にもキャッシュにも触れない純粋な関数
//! - `DiscordVoiceAccess` はチャンネルと役職の権限をキャッシュから、Bot の役職を REST から取って判定する
//!   (`GUILD_MEMBERS` の Intent を使わないため、キャッシュの Bot の役職は起動の後の変更で古くなりうる)

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use twilight_cache_inmemory::DefaultInMemoryCache;
use twilight_http::Client;
use twilight_model::channel::permission_overwrite::PermissionOverwrite;
use twilight_model::channel::ChannelType;
use twilight_model::guild::Permissions;

use super::bot_permissions::BotPermissions;
use crate::audio::access::{AccessVerdict, Denial, VoiceAccess, VoicePermission};
use crate::domain::{ChannelId, GuildId, UserId};

/// 参加に要る権限と、足りないときに挙げる名前。挙げる順に並べる。
const REQUIRED: [(Permissions, VoicePermission); 3] = [
	(Permissions::VIEW_CHANNEL, VoicePermission::ViewChannel),
	(Permissions::CONNECT, VoicePermission::Connect),
	(Permissions::SPEAK, VoicePermission::Speak),
];

/// チャンネルでの Bot の権限と人数から、参加してよいかを決める。
///
/// - 足りない権限があれば、すべて挙げて断る (満員より先に見る)
/// - 人数の上限 (1 以上) に達していて `MOVE_MEMBERS` が無ければ、満員として断る。上限 0 と None は無制限
///
/// # 引数
/// - `perms`: チャンネルの権限の上書きを適用した Bot の権限
/// - `user_limit`: チャンネルの人数の上限
/// - `occupants`: チャンネルにいる利用者の数 (この Bot 自身を除く)
///
/// # 戻り値
/// `Allowed` か `Denied`。`Unknown` は返さない
///
/// # 呼び出し例
/// ```ignore
/// let verdict = judge(perms, channel.user_limit, occupants);
/// ```
pub fn judge(perms: Permissions, user_limit: Option<u32>, occupants: u32) -> AccessVerdict {
	let missing: Vec<VoicePermission> = REQUIRED
		.iter()
		.filter(|(perm, _)| !perms.contains(*perm))
		.map(|(_, name)| *name)
		.collect();
	if !missing.is_empty() {
		return AccessVerdict::Denied(Denial::Missing(missing));
	}
	let full = user_limit.is_some_and(|limit| limit > 0 && occupants >= limit);
	if full && !perms.contains(Permissions::MOVE_MEMBERS) {
		return AccessVerdict::Denied(Denial::Full);
	}
	AccessVerdict::Allowed
}

/// チャンネルにいる利用者を、この Bot 自身を除いて数える (Bot は数える)。
///
/// - 回復の再接続では、Bot 自身がまだチャンネルに残っていることがあるため除く
///
/// # 引数
/// - `users`: チャンネルにいる利用者
/// - `bot_id`: この Bot のユーザー ID
///
/// # 戻り値
/// 人数
///
/// # 呼び出し例
/// ```ignore
/// let occupants = count_occupants(states.map(|s| s.user_id()), bot_id);
/// ```
pub fn count_occupants(users: impl IntoIterator<Item = UserId>, bot_id: UserId) -> u32 {
	let count = users.into_iter().filter(|user| *user != bot_id).count();
	u32::try_from(count).unwrap_or(u32::MAX)
}

/// キャッシュから複製した、判定に要るボイスチャンネルの情報。
struct VoiceChannelInfo {
	kind: ChannelType,
	overwrites: Vec<PermissionOverwrite>,
	user_limit: Option<u32>,
}

/// Discord (キャッシュと REST) で参加の前の確認をする `VoiceAccess` の本番の実装。
pub struct DiscordVoiceAccess {
	cache: Arc<DefaultInMemoryCache>,
	bot: BotPermissions,
	bot_id: UserId,
}

impl DiscordVoiceAccess {
	/// 確認役を作る。
	///
	/// # 引数
	/// - `http`: Bot の役職を取り直す REST のクライアント
	/// - `cache`: チャンネル・役職・ボイスの状態を引くキャッシュ
	/// - `bot_id`: この Bot のユーザー ID
	/// - `rest_timeout`: REST の上限時間 (`voice.access_check_timeout_secs`)
	///
	/// # 戻り値
	/// 確認役
	///
	/// # 呼び出し例
	/// ```ignore
	/// let access = DiscordVoiceAccess::new(http, cache, bot_id, Duration::from_secs(3));
	/// ```
	pub fn new(
		http: Arc<Client>,
		cache: Arc<DefaultInMemoryCache>,
		bot_id: UserId,
		rest_timeout: Duration,
	) -> Self {
		Self {
			bot: BotPermissions::new(http, cache.clone(), bot_id, rest_timeout),
			cache,
			bot_id,
		}
	}

	/// キャッシュからボイスチャンネルの情報を複製する。参照はこの中で手放す。
	///
	/// # 引数
	/// - `guild`: ギルド
	/// - `channel`: 入ろうとするチャンネル
	///
	/// # 戻り値
	/// チャンネルの情報
	///
	/// # エラー
	/// 確かめない理由 (無い、別のギルドのもの、ボイスチャンネル (`GuildVoice`) でない)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let info = self.voice_channel(guild, channel)?;
	/// ```
	fn voice_channel(
		&self,
		guild: GuildId,
		channel: ChannelId,
	) -> Result<VoiceChannelInfo, &'static str> {
		let Some(cached) = self.cache.channel(channel) else {
			return Err("チャンネルがキャッシュに無いため、権限を確かめません");
		};
		if cached.guild_id != Some(guild) {
			return Err("別のギルドのチャンネルのため、権限を確かめません");
		}
		if cached.kind != ChannelType::GuildVoice {
			return Err("ボイスチャンネルでない (ステージチャンネルなど) ため、権限を確かめません");
		}
		Ok(VoiceChannelInfo {
			kind: cached.kind,
			overwrites: cached.permission_overwrites.clone().unwrap_or_default(),
			user_limit: cached.user_limit,
		})
	}
}

#[async_trait]
impl VoiceAccess for DiscordVoiceAccess {
	/// チャンネルでの Bot の権限と人数から、参加してよいかを確かめる。
	///
	/// - チャンネル・ギルド・Bot の役職のどれかが分からなければ `Unknown` (debug に残す)。
	///   Bot の役職の一部がキャッシュに無いときも `Unknown`
	/// - 判定は `judge`。人数は Bot 自身を除いて数える
	///
	/// # 引数
	/// - `guild`: ギルド
	/// - `channel`: 入ろうとするチャンネル
	///
	/// # 戻り値
	/// `Allowed`、`Denied` (理由つき)、確かめられなければ `Unknown`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let verdict = access.check(guild, channel).await;
	/// ```
	async fn check(&self, guild: GuildId, channel: ChannelId) -> AccessVerdict {
		let info = match self.voice_channel(guild, channel) {
			Ok(info) => info,
			Err(reason) => {
				tracing::debug!(guild = guild.get(), channel = channel.get(), "{reason}");
				return AccessVerdict::Unknown;
			}
		};
		let perms = match self
			.bot
			.in_channel(guild, info.kind, &info.overwrites)
			.await
		{
			Ok(perms) => perms,
			Err(reason) => {
				tracing::debug!(guild = guild.get(), "{reason}");
				return AccessVerdict::Unknown;
			}
		};
		// 声の状態のロックは集めた後に手放す
		let users: Vec<UserId> = match self.cache.voice_channel_states(channel) {
			Some(states) => states.map(|state| state.user_id()).collect(),
			None => Vec::new(),
		};
		judge(perms, info.user_limit, count_occupants(users, self.bot_id))
	}
}

//! 添付ファイルのメッセージの取り直し (`AttachmentSource`) と、その権限の判定。
//! - `can_read_history` は Discord にもキャッシュにも触れない純粋な関数
//! - `DiscordAttachments` はチャンネルをキャッシュから、Bot の役職とメッセージを REST から取る
//! - 添付の URL は署名付きのため、ログとエラーの文言に入れない。
//!   twilight の誤りの文言は応答の本文 (添付の URL を含みうる) を含むため、使わない

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use twilight_cache_inmemory::DefaultInMemoryCache;
use twilight_http::error::{Error as HttpError, ErrorType};
use twilight_http::Client;
use twilight_model::channel::permission_overwrite::PermissionOverwrite;
use twilight_model::channel::ChannelType;
use twilight_model::guild::Permissions;

use super::bot_permissions::BotPermissions;
use crate::domain::{
	AttachmentParts, AttachmentRef, ChannelId, GuildId, ResolveError, ResolveErrorCode, UserId,
};

/// 添付のあるメッセージを読み直すのに、どのチャンネルでも要る権限。
pub const READ_HISTORY_REQUIRED: Permissions =
	Permissions::VIEW_CHANNEL.union(Permissions::READ_MESSAGE_HISTORY);
/// ボイスチャンネルのテキストを読み直すのに、追加で要る権限。
pub const VOICE_TEXT_REQUIRED: Permissions = Permissions::CONNECT;
/// `VOICE_TEXT_REQUIRED` を求めるチャンネルの種類。
const VOICE_TEXT_KINDS: [ChannelType; 1] = [ChannelType::GuildVoice];
/// メッセージかチャンネルが無いときの状態コード。
const STATUS_NOT_FOUND: u16 = 404;
/// 読む権限が無いときの状態コード。
const STATUS_FORBIDDEN: u16 = 403;

/// 添付のメッセージを Discord から取り直す窓口。試験では偽物に差し替える。
#[async_trait]
pub trait AttachmentSource: Send + Sync {
	/// そのチャンネルのメッセージを Bot が取り直せるかを確かめる。
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	///
	/// # 戻り値
	/// 権限があると確かめられれば true。権限が無い、または確かめられなければ false
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !source.can_refetch(parts.channel).await { /* NoHistoryPermission */ }
	/// ```
	async fn can_refetch(&self, channel: ChannelId) -> bool;

	/// 添付のあるメッセージを取り直し、その添付を返す。
	///
	/// # 引数
	/// - `parts`: 添付の識別子の中身
	///
	/// # 戻り値
	/// 新しい URL を持つ添付の参照
	///
	/// # エラー
	/// - `AttachmentGone`: メッセージか添付が無い
	/// - `NoHistoryPermission`: 読む権限が無い
	/// - `ResolveError::Timeout`: 上限時間を過ぎた
	/// - `Internal`: 他の失敗
	///
	/// # 呼び出し例
	/// ```ignore
	/// let fresh = source.fetch(&parts).await?;
	/// ```
	async fn fetch(&self, parts: &AttachmentParts) -> Result<AttachmentRef, ResolveError>;
}

/// チャンネルでの Bot の権限から、添付のメッセージを取り直せるかを決める。
///
/// # 引数
/// - `perms`: チャンネルの権限の上書きを適用した Bot の権限
/// - `kind`: チャンネルの種類 (スレッドなら親のもの)
///
/// # 戻り値
/// `READ_HISTORY_REQUIRED` をすべて持ち、ボイスチャンネルなら `VOICE_TEXT_REQUIRED` も持てば true
///
/// # 呼び出し例
/// ```ignore
/// let ok = can_read_history(perms, ChannelType::GuildText);
/// ```
pub fn can_read_history(perms: Permissions, kind: ChannelType) -> bool {
	let required = if VOICE_TEXT_KINDS.contains(&kind) {
		READ_HISTORY_REQUIRED | VOICE_TEXT_REQUIRED
	} else {
		READ_HISTORY_REQUIRED
	};
	perms.contains(required)
}

/// キャッシュから複製した、権限の判定に要るチャンネルの情報。
struct ChannelInfo {
	guild: GuildId,
	kind: ChannelType,
	overwrites: Vec<PermissionOverwrite>,
}

/// Discord (キャッシュと REST) で添付を取り直す `AttachmentSource` の本番の実装。
pub struct DiscordAttachments {
	http: Arc<Client>,
	cache: Arc<DefaultInMemoryCache>,
	bot: BotPermissions,
	timeout: Duration,
}

impl DiscordAttachments {
	/// 取り直し役を作る。
	///
	/// # 引数
	/// - `http`: REST のクライアント
	/// - `cache`: チャンネルと役職を引くキャッシュ
	/// - `bot_id`: この Bot のユーザー ID
	/// - `timeout`: REST の 1 回の上限時間 (`direct.discord_fetch_timeout_secs`)
	///
	/// # 戻り値
	/// 取り直し役
	///
	/// # 呼び出し例
	/// ```ignore
	/// let source = DiscordAttachments::new(http, cache, bot_id, Duration::from_secs(5));
	/// ```
	pub fn new(
		http: Arc<Client>,
		cache: Arc<DefaultInMemoryCache>,
		bot_id: UserId,
		timeout: Duration,
	) -> Self {
		Self {
			bot: BotPermissions::new(http.clone(), cache.clone(), bot_id, timeout),
			http,
			cache,
			timeout,
		}
	}

	/// キャッシュから、権限の判定に要るチャンネルの情報を複製する。参照はこの中で手放す。
	///
	/// - スレッドは、権限を決める親のチャンネルの種類と上書きを返す
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	///
	/// # 戻り値
	/// チャンネルの情報
	///
	/// # エラー
	/// 確かめない理由 (キャッシュに無い、ギルドのチャンネルでない、スレッドの親が無い)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let info = self.channel_info(channel)?;
	/// ```
	fn channel_info(&self, channel: ChannelId) -> Result<ChannelInfo, &'static str> {
		let (guild, kind, overwrites, parent) = {
			let Some(cached) = self.cache.channel(channel) else {
				return Err("チャンネルがキャッシュに無いため、取り直しません");
			};
			let Some(guild) = cached.guild_id else {
				return Err("ギルドのチャンネルでないため、取り直しません");
			};
			(
				guild,
				cached.kind,
				cached.permission_overwrites.clone().unwrap_or_default(),
				cached.parent_id,
			)
		};
		if !kind.is_thread() {
			return Ok(ChannelInfo {
				guild,
				kind,
				overwrites,
			});
		}
		let Some(parent) = parent.and_then(|id| self.cache.channel(id)) else {
			return Err("スレッドの親がキャッシュに無いため、取り直しません");
		};
		Ok(ChannelInfo {
			guild,
			kind: parent.kind,
			overwrites: parent.permission_overwrites.clone().unwrap_or_default(),
		})
	}
}

#[async_trait]
impl AttachmentSource for DiscordAttachments {
	/// チャンネルでの Bot の権限を、キャッシュのチャンネルと REST で取り直した役職から確かめる。
	///
	/// - チャンネル・ギルド・役職のどれかが分からなければ false (debug に残す)
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	///
	/// # 戻り値
	/// `can_read_history` を満たせば true
	///
	/// # 呼び出し例
	/// ```ignore
	/// let ok = source.can_refetch(channel).await;
	/// ```
	async fn can_refetch(&self, channel: ChannelId) -> bool {
		let info = match self.channel_info(channel) {
			Ok(info) => info,
			Err(reason) => {
				tracing::debug!(channel = channel.get(), "{reason}");
				return false;
			}
		};
		match self
			.bot
			.in_channel(info.guild, info.kind, &info.overwrites)
			.await
		{
			Ok(perms) => can_read_history(perms, info.kind),
			Err(reason) => {
				tracing::debug!(
					guild = info.guild.get(),
					channel = channel.get(),
					"{reason}"
				);
				false
			}
		}
	}

	/// メッセージを REST で取り直し、識別子の添付を探す。
	///
	/// # 引数
	/// - `parts`: 添付の識別子の中身
	///
	/// # 戻り値
	/// 新しい URL を持つ添付の参照
	///
	/// # エラー
	/// - `AttachmentGone`: 404、またはメッセージにその添付が無い
	/// - `NoHistoryPermission`: 403
	/// - `ResolveError::Timeout`: `timeout` を過ぎた
	/// - `Internal`: 他の状態コード、通信や本文の読み取りの失敗
	///
	/// # 呼び出し例
	/// ```ignore
	/// let fresh = source.fetch(&parts).await?;
	/// ```
	async fn fetch(&self, parts: &AttachmentParts) -> Result<AttachmentRef, ResolveError> {
		let request = async {
			let response = self
				.http
				.message(parts.channel, parts.message)
				.await
				.map_err(|e| http_error(&e))?;
			response
				.model()
				.await
				.map_err(|_| coded(ResolveErrorCode::Internal, "message body unreadable"))
		};
		let message = tokio::time::timeout(self.timeout, request)
			.await
			.map_err(|_| ResolveError::Timeout)??;
		message
			.attachments
			.iter()
			.find(|attachment| attachment.id == parts.attachment)
			.map(|attachment| {
				AttachmentRef::from_twilight(parts.channel, parts.message, attachment)
			})
			.ok_or_else(|| coded(ResolveErrorCode::AttachmentGone, "attachment removed"))
	}
}

/// REST の失敗を解決の誤りにする。文言には状態コードと種類だけを入れる。
///
/// # 引数
/// - `error`: twilight-http の失敗
///
/// # 戻り値
/// 404 は `AttachmentGone`、403 は `NoHistoryPermission`、twilight の時間切れは `Timeout`、他は `Internal`
///
/// # 呼び出し例
/// ```ignore
/// .map_err(|e| http_error(&e))?
/// ```
fn http_error(error: &HttpError) -> ResolveError {
	match error.kind() {
		ErrorType::Response { status, .. } => match status.get() {
			STATUS_NOT_FOUND => coded(ResolveErrorCode::AttachmentGone, "message not found"),
			STATUS_FORBIDDEN => coded(ResolveErrorCode::NoHistoryPermission, "message forbidden"),
			other => coded(
				ResolveErrorCode::Internal,
				format!("discord status {other}"),
			),
		},
		ErrorType::RequestTimedOut => ResolveError::Timeout,
		ErrorType::Unauthorized => coded(ResolveErrorCode::Internal, "discord token rejected"),
		_ => coded(ResolveErrorCode::Internal, "discord request failed"),
	}
}

/// 符号付きの解決の誤りを作る。
///
/// # 引数
/// - `code`: 誤りの分類
/// - `message`: 文言 (URL を含めない)
///
/// # 戻り値
/// `ResolveError::Worker`
///
/// # 呼び出し例
/// ```ignore
/// coded(ResolveErrorCode::AttachmentGone, "attachment removed")
/// ```
fn coded(code: ResolveErrorCode, message: impl Into<String>) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.into(),
	}
}

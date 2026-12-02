//! 管理系のコマンド (`?setting`)。
//! - `SettingContext::run`: 権限の判定 (サーバー管理者か、タイムアウト中か、Bot 管理者か)、保存、返信。
//!   サーバー管理者か・タイムアウト中かは呼び出し側 (Dispatcher) がキャッシュから求めて渡す
//! - `apply_setting`: 権限の確認を済ませた操作を保存し、結果の通知を返す (Discord には触れない)
//! - DB を待つ処理は `SettingContext::wait_limit` で打ち切り、`error.read_failed` などを返す

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::commands::SettingCommand;
use crate::db::{settings, DbError, DbHandles};
use crate::domain::{ChannelId, GuildId, UserId};
use crate::gateway::notifier::DiscordNotifier;
use crate::gateway::route::{setting_access, SettingAccess};
use crate::guild::message::GuildMessage;
use crate::guild::notifier::Notice;
use crate::guild::registry::{GuildRegistry, SendError};
use crate::lang::GuildLangs;

/// 利用者へ返す文面のキー。
mod keys {
	pub const NO_PERMISSION: &str = "error.no_permission";
	pub const READ_FAILED: &str = "error.read_failed";
	pub const SAVE_FAILED: &str = "error.save_failed";
	pub const SAVE_SLOW: &str = "error.save_slow";
}

/// メールボックスが満杯のとき、`SettingsChanged` が届くのを待つ上限。
/// アクターの 1 メッセージの処理は音声の呼び出しの上限 (既定 10 秒) の数回分で終わるため、それより長くする
const SETTINGS_CHANGED_SEND_LIMIT: Duration = Duration::from_secs(60);

/// `?setting` の実行者。
#[derive(Debug, Clone, Copy)]
pub struct SettingAuthor {
	/// 実行者
	pub user: UserId,
	/// サーバー管理者か (ギルド全体の権限で判定したもの)
	pub server_admin: bool,
	/// タイムアウト中か
	pub timed_out: bool,
}

/// `?setting` の実行に使う部品。Dispatcher が持つものを借りて作る。
///
/// 呼び出し方:
/// ```ignore
/// let context = SettingContext { db: &db, registry: &registry, langs: &langs, notifier: &notifier, wait_limit };
/// context.run(guild, channel, author, command).await;
/// ```
pub struct SettingContext<'a> {
	/// DB のハンドル
	pub db: &'a DbHandles,
	/// ギルドのアクターの登録簿
	pub registry: &'a Arc<GuildRegistry>,
	/// サーバーごとの言語の表
	pub langs: &'a Arc<GuildLangs>,
	/// 返信の送信口
	pub notifier: &'a DiscordNotifier,
	/// DB の読み書きを待つ上限
	pub wait_limit: Duration,
}

impl SettingContext<'_> {
	/// `?setting`: サーバー管理者か Bot 管理者なら設定を変える。
	///
	/// - タイムアウト中のメンバーは、サーバー管理者でなければ断る
	/// - Bot 管理者かを読めない、または `wait_limit` を過ぎたら `error.read_failed`
	/// - 権限が無ければ `error.no_permission`
	///
	/// # 引数
	/// - `guild`: 対象のギルド
	/// - `channel`: 返信先
	/// - `author`: 実行者と、その権限の判定
	/// - `command`: 解析済みの操作
	///
	/// # 呼び出し例
	/// ```ignore
	/// context.run(guild, message.channel_id, author, command).await;
	/// ```
	pub async fn run(
		&self,
		guild: GuildId,
		channel: ChannelId,
		author: SettingAuthor,
		command: SettingCommand,
	) {
		let user = author.user;
		let allowed = match setting_access(author.server_admin, author.timed_out) {
			SettingAccess::Allowed => true,
			SettingAccess::Denied => false,
			SettingAccess::CheckBotAdmin => {
				let read = self
					.db
					.reader
					.read(move |c| settings::is_admin(c, guild, user));
				match tokio::time::timeout(self.wait_limit, read).await {
					Ok(Ok(found)) => found,
					Ok(Err(error)) => {
						tracing::error!(guild = guild.get(), %error, "Bot 管理者かを読めませんでした");
						self.reply(guild, channel, keys::READ_FAILED).await;
						return;
					}
					Err(_) => {
						tracing::warn!(
							guild = guild.get(),
							"Bot 管理者かの読み取りが上限時間を過ぎたため打ち切りました"
						);
						self.reply(guild, channel, keys::READ_FAILED).await;
						return;
					}
				}
			}
		};
		if !allowed {
			self.reply(guild, channel, keys::NO_PERMISSION).await;
			return;
		}
		self.apply_and_reply(guild, channel, command).await;
	}

	/// 設定を保存し、結果を返信する。
	///
	/// - 保存は別タスクで行い、`wait_limit` を過ぎたら `error.save_slow` を先に返して保存の終わりを待ち続ける
	///   (打ち切ると、書き込みだけ済んで言語の表やアクターへの通知が抜け、DB とずれるため)
	/// - 保存が終わったら結果の通知を返す。書き込めなければ `error.save_failed`
	///
	/// # 引数
	/// - `guild`: 対象のギルド
	/// - `channel`: 返信先
	/// - `command`: 解析済みの操作 (権限の確認は済ませておく)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.apply_and_reply(guild, channel, command).await;
	/// ```
	async fn apply_and_reply(&self, guild: GuildId, channel: ChannelId, command: SettingCommand) {
		let db = self.db.clone();
		let registry = Arc::clone(self.registry);
		let langs = Arc::clone(self.langs);
		let mut task =
			tokio::spawn(
				async move { apply_setting(&db, &registry, &langs, guild, &command).await },
			);
		let joined = match tokio::time::timeout(self.wait_limit, &mut task).await {
			Ok(joined) => joined,
			Err(_) => {
				tracing::warn!(
					guild = guild.get(),
					"設定の保存が上限時間を過ぎたため、待っていることを先に返します"
				);
				self.reply(guild, channel, keys::SAVE_SLOW).await;
				task.await
			}
		};
		match joined {
			Ok(Ok(notice)) => {
				self.notifier.send_in(Some(guild), channel, notice).await;
			}
			Ok(Err(error)) => {
				tracing::error!(guild = guild.get(), %error, "設定を保存できませんでした");
				self.reply(guild, channel, keys::SAVE_FAILED).await;
			}
			Err(error) => {
				tracing::error!(guild = guild.get(), %error, "設定の保存の処理が異常終了しました");
				self.reply(guild, channel, keys::SAVE_FAILED).await;
			}
		}
	}

	/// 引数の無い文面を、サーバーの言語で返信する。失敗は送信側でログに残す。
	///
	/// # 引数
	/// - `guild`: 対象のギルド
	/// - `channel`: 返信先
	/// - `key`: 文面のキー
	///
	/// # 呼び出し例
	/// `self.reply(guild, channel, keys::NO_PERMISSION).await;`
	async fn reply(&self, guild: GuildId, channel: ChannelId, key: &'static str) {
		self.notifier
			.send_in(Some(guild), channel, notice(key, Vec::new()))
			.await;
	}
}

/// 結果の通知を作る。引数なしなら `args` は空。
///
/// # 引数
/// - `key`: 文面のキー
/// - `args`: 文面に埋める値 (名前と値)
///
/// # 戻り値
/// 文字だけの通知
///
/// # 呼び出し例
/// `notice("setting.lang", Vec::new())`
fn notice(key: &'static str, args: Vec<(&'static str, String)>) -> Notice {
	Notice::text(key, args)
}

/// ユーザーのメンションの文字列。
///
/// # 引数
/// - `id`: ユーザー ID の値
///
/// # 戻り値
/// `<@id>` の形の文字列
///
/// # 呼び出し例
/// `mention(user.get())`
fn mention(id: u64) -> String {
	format!("<@{id}>")
}

/// `?setting` を適用する。
///
/// - 権限 (サーバー管理者か Bot 管理者) の確認を済ませてから呼ぶ
/// - 書き込みは DbWriter を通す。書き込めたら、動いているアクターへ `SettingsChanged` を送る
///   (管理者と言語はアクターの設定に含まれないため送らない)
/// - アクターが動いていなければ送らない (キャッシュが無いため)
/// - メールボックスが満杯なら、空くのを別タスクで待って送る (`send_settings_changed`)。
///   設定は書き込み済みなので、待たずに成功として返す
///
/// # 引数
/// - `db`: DB のハンドル
/// - `registry`: ギルドのアクターの登録簿
/// - `langs`: サーバーごとの言語の表 (`?setting lang` の保存に成功したら更新する)
/// - `guild`: 対象のギルド
/// - `command`: 解析済みの操作
///
/// # 戻り値
/// 利用者へ返す通知。
///
/// # エラー
/// - DB の書き込みの失敗
///
/// # 呼び出し例
/// ```ignore
/// let notice = apply_setting(&db, &registry, &langs, guild, &SettingCommand::QueueLimit(30)).await?;
/// ```
pub async fn apply_setting(
	db: &DbHandles,
	registry: &GuildRegistry,
	langs: &GuildLangs,
	guild: GuildId,
	command: &SettingCommand,
) -> Result<Notice, DbError> {
	let result = match command {
		SettingCommand::AdminAdd(user) => {
			let user = *user;
			let added = db
				.writer
				.run(move |c| settings::add_admin(c, guild, user))
				.await?;
			let key = if added {
				"setting.admin_added"
			} else {
				"setting.admin_already"
			};
			// 管理者はアクターの設定に含まれないため SettingsChanged は送らない (再生中の設定の読み直しを起こさない)
			return Ok(notice(key, vec![("user", mention(user.get()))]));
		}
		SettingCommand::AdminRemove(user) => {
			let user = *user;
			let removed = db
				.writer
				.run(move |c| settings::remove_admin(c, guild, user))
				.await?;
			let key = if removed {
				"setting.admin_removed"
			} else {
				"setting.admin_missing"
			};
			return Ok(notice(key, vec![("user", mention(user.get()))]));
		}
		SettingCommand::QueueLimit(value) => {
			let value = *value;
			db.writer
				.run(move |c| settings::set_queue_limit(c, guild, value))
				.await?;
			notice("setting.queue_limit", vec![("value", value.to_string())])
		}
		SettingCommand::PlaylistLimit(value) => {
			let value = *value;
			db.writer
				.run(move |c| settings::set_playlist_limit(c, guild, value))
				.await?;
			notice("setting.playlist_limit", vec![("value", value.to_string())])
		}
		SettingCommand::AutoLeave(secs) => {
			let secs = *secs;
			db.writer
				.run(move |c| settings::set_alone_timeout(c, guild, secs))
				.await?;
			if secs == 0 {
				notice("setting.autoleave_off", Vec::new())
			} else {
				notice("setting.autoleave", vec![("secs", secs.to_string())])
			}
		}
		SettingCommand::Lang(lang) => {
			let lang = *lang;
			db.writer
				.run(move |c| settings::set_lang(c, guild, lang))
				.await?;
			// 保存できた後にだけ表を変える。アクターは言語を持たないので SettingsChanged は送らない
			langs.set(guild, lang);
			return Ok(notice("setting.lang", Vec::new()));
		}
	};
	match registry.send_existing(guild, GuildMessage::SettingsChanged) {
		Ok(()) | Err(SendError::NotRunning) => {}
		Err(SendError::Busy) => {
			if let Some(tx) = registry.existing_sender(guild) {
				tokio::spawn(send_settings_changed(tx, guild));
			}
		}
	}
	Ok(result)
}

/// 満杯のメールボックスへ `SettingsChanged` を待って送る。上限は `SETTINGS_CHANGED_SEND_LIMIT`。
///
/// - アクターは設定を覚えたまま使うため、届かないと古い設定のまま動く。満杯でも捨てずに空くのを待つ
/// - 上限を過ぎた、またはアクターが終わったら警告を残して諦める (アクターが終われば設定はセッションの始めに読み直す)
///
/// # 引数
/// - `tx`: アクターのメールボックスの送信口
/// - `guild`: 対象のギルド (ログに使う)
///
/// # 呼び出し例
/// ```ignore
/// tokio::spawn(send_settings_changed(tx, guild));
/// ```
async fn send_settings_changed(tx: mpsc::Sender<GuildMessage>, guild: GuildId) {
	let sent = tokio::time::timeout(
		SETTINGS_CHANGED_SEND_LIMIT,
		tx.send(GuildMessage::SettingsChanged),
	)
	.await;
	if !matches!(sent, Ok(Ok(()))) {
		tracing::warn!(
			guild = guild.get(),
			"設定の変更をアクターへ伝えられませんでした"
		);
	}
}

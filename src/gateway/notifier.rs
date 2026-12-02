//! Discord への通知の送信 (`Notifier` の実装)。
//! - 文面は送り先のチャンネルのサーバーの言語で作る (チャンネルからサーバーはキャッシュで引く)。
//!   サーバーが分かっている送り手は `send_in` で渡す (`Ready` の直後で `GuildCreate` の前は、キャッシュにチャンネルが無く引けないため)
//! - 通知は `notice_embed` で Embed にして送る。本文に置いた利用者のメンションは Embed の中なので通知音を鳴らさない
//! - カードは、送る時点のキャッシュからリクエストした人の名前とアイコンを引いてフッターに出す
//! - Discord がカードを拒んだら (400 の応答、送る前の検査の失敗)、旧 Bot と同じ簡易表示で送り直す
//! - 再試行は twilight-http に任せる。twilight-http の時間切れは HTTP の要求だけに掛かり、
//!   レート制限の待ちと 429 の後の再送には掛からないため、送信 1 回の全体を `SEND_TIMEOUT` で打ち切る
//! - 失敗は warn のログを残し、None / false を返す
//! - 画像の付いた Embed を送ったり書き換えたりしたら、`ui.image_recheck_secs` の後にメッセージを読み、
//!   Discord が画像を取れていなければ (幅と高さが 0)、同じ Embed で 1 回だけ編集し直す。
//!   Discord は編集のたびに画像を取り直すため、一時的な取得の失敗で画像の無いカードが残るのを防ぐ

use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use twilight_cache_inmemory::DefaultInMemoryCache;
use twilight_http::error::{Error as HttpError, ErrorType};
use twilight_http::response::StatusCode;
use twilight_http::Client;
use twilight_model::channel::message::component::Component;
use twilight_model::channel::message::Embed;

use super::requester::lookup_requester;
use crate::config::UiConfig;
use crate::domain::{ChannelId, GuildId};
use crate::guild::notifier::{MessageRef, Notice, Notifier};
use crate::lang::GuildLangs;
use crate::messages::{MessageCatalog, Messages};
use crate::ui::embed::{card_fallback_embed, notice_embed};

/// Discord への送信 1 回 (レート制限の待ちと再送を含む) を待つ上限。設定項目に無いため固定値にする。
/// - 混雑で 429 が続いても、返信やボタンの差し替えのタスクが溜まり続けないようにする
pub const SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Discord への送信を `SEND_TIMEOUT` で打ち切る。
///
/// # 引数
/// - `request`: twilight-http の要求 (送信から本文の受信まで)
///
/// # 戻り値
/// 上限までに終われば要求の結果。過ぎたら None
///
/// # 呼び出し例
/// ```ignore
/// let Some(result) = within_send_timeout(self.http.create_message(channel)).await else { ... };
/// ```
pub async fn within_send_timeout<T>(request: impl IntoFuture<Output = T>) -> Option<T> {
	tokio::time::timeout(SEND_TIMEOUT, request.into_future())
		.await
		.ok()
}

/// 送信や編集の結果。
enum Delivery {
	/// 届いた。送信なら送ったメッセージの場所を持つ
	Done(Option<MessageRef>),
	/// Discord が中身を拒んだ (400、送る前の検査の失敗)。簡易表示で送り直す価値がある
	Rejected,
	/// それ以外の失敗 (通信、400 以外の 4xx、5xx、応答を読めないなど)
	Failed,
}

/// Discord へ通知を送る `Notifier`。
///
/// 呼び出し方:
/// ```ignore
/// let notifier = DiscordNotifier::new(http, cache, catalog, langs, config.ui.clone(), config.bot.prefix.clone());
/// let sent = notifier.send(channel, notice).await;
/// ```
pub struct DiscordNotifier {
	http: Arc<Client>,
	cache: Arc<DefaultInMemoryCache>,
	catalog: Arc<MessageCatalog>,
	langs: Arc<GuildLangs>,
	ui: UiConfig,
	prefix: String,
}

impl DiscordNotifier {
	/// 送信口を作る。
	///
	/// # 引数
	/// - `http`: Discord の HTTP クライアント
	/// - `cache`: Gateway のキャッシュ (リクエストした人の名前とアイコンを引く)
	/// - `catalog`: 言語ごとのメッセージ表
	/// - `langs`: サーバーごとの言語の表
	/// - `ui`: Embed の URL の雛形
	/// - `prefix`: コマンドの接頭辞 (本文の `{prefix}` を置き換える)
	///
	/// # 戻り値
	/// 送信口
	///
	/// # 呼び出し例
	/// ```ignore
	/// let notifier = DiscordNotifier::new(http, cache, catalog, langs, config.ui.clone(), "?".into());
	/// ```
	pub fn new(
		http: Arc<Client>,
		cache: Arc<DefaultInMemoryCache>,
		catalog: Arc<MessageCatalog>,
		langs: Arc<GuildLangs>,
		ui: UiConfig,
		prefix: String,
	) -> Self {
		Self {
			http,
			cache,
			catalog,
			langs,
			ui,
			prefix,
		}
	}

	/// 送り先のサーバーの言語のメッセージ表。
	///
	/// - `guild` があればそのサーバーの言語。無ければチャンネルからサーバーをキャッシュで引く。
	///   引けなければ既定の言語
	///
	/// # 引数
	/// - `guild`: 送り手が知っている送り先のサーバー (知らなければ None)
	/// - `channel`: 送り先のテキストチャンネル (スレッドも可)
	///
	/// # 戻り値
	/// そのサーバーの言語のメッセージ表
	///
	/// # 呼び出し例
	/// ```ignore
	/// let embed = notice_embed(self.messages_for(None, channel), &self.ui, &self.prefix, notice, None);
	/// ```
	fn messages_for(&self, guild: Option<GuildId>, channel: ChannelId) -> &Messages {
		let guild = guild.or_else(|| {
			self.cache
				.channel(channel)
				.and_then(|channel| channel.guild_id)
		});
		self.catalog.get(self.langs.get(guild))
	}

	/// 通知を Embed にする。カードなら、キャッシュからリクエストした人の表示を引いて渡す。
	///
	/// # 引数
	/// - `guild`: 送り先のサーバー (知らなければ None。文面の言語を決める)
	/// - `channel`: 送り先のテキストチャンネル (`guild` が無いとき文面の言語を決める)
	/// - `notice`: 通知
	///
	/// # 戻り値
	/// 通知の Embed
	///
	/// # 呼び出し例
	/// ```ignore
	/// let embed = self.embed(None, channel, &notice);
	/// ```
	fn embed(&self, guild: Option<GuildId>, channel: ChannelId, notice: &Notice) -> Embed {
		let requester = notice.card.as_ref().and_then(|card| {
			let (guild, user) = card.requester();
			lookup_requester(&self.cache, &self.ui, guild, user)
		});
		notice_embed(
			self.messages_for(guild, channel),
			&self.ui,
			&self.prefix,
			notice,
			requester.as_ref(),
		)
	}

	/// カードの通知の簡易表示。カードでなければ None。
	///
	/// # 引数
	/// - `guild`: 送り先のサーバー (知らなければ None。文面の言語を決める)
	/// - `channel`: 送り先のテキストチャンネル (`guild` が無いとき文面の言語を決める)
	/// - `notice`: 通知
	///
	/// # 戻り値
	/// 簡易表示の Embed。カードでなければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// let fallback = self.fallback(None, channel, &notice)?;
	/// ```
	fn fallback(
		&self,
		guild: Option<GuildId>,
		channel: ChannelId,
		notice: &Notice,
	) -> Option<Embed> {
		notice
			.card
			.as_ref()
			.map(|card| card_fallback_embed(self.messages_for(guild, channel), notice.key, card))
	}

	/// 送り先のサーバーを指定して通知を送る。カードを拒まれたら簡易表示で送り直す。
	///
	/// - 文面は `guild` の言語で作る。None ならチャンネルからキャッシュで引く (`Notifier::send` と同じ)
	/// - 送り手が文面に差し込む文を `guild` の言語で作ったときに使う (内と外で言語が混ざらないように)
	///
	/// # 引数
	/// - `guild`: 送り先のサーバー (DM なら None)
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 戻り値
	/// 送ったメッセージの場所。失敗したら None
	///
	/// # 呼び出し例
	/// ```ignore
	/// notifier.send_in(Some(guild), channel, Notice::text(key, args)).await;
	/// ```
	pub async fn send_in(
		&self,
		guild: Option<GuildId>,
		channel: ChannelId,
		notice: Notice,
	) -> Option<MessageRef> {
		match self
			.post(channel, self.embed(guild, channel, &notice), &[])
			.await
		{
			Delivery::Done(sent) => sent,
			Delivery::Rejected => {
				let fallback = self.fallback(guild, channel, &notice)?;
				tracing::warn!(
					channel = channel.get(),
					key = notice.key,
					"カードを拒まれたため簡易表示で送り直します"
				);
				self.send_embed(channel, fallback, &[]).await
			}
			Delivery::Failed => None,
		}
	}

	/// Embed とボタンを 1 通のメッセージとして送る。
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `embed`: 本文
	/// - `components`: ボタン (空なら付けない)
	///
	/// # 戻り値
	/// 送ったメッセージの場所。失敗したら None (warn のログを残す)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let sent = notifier.send_embed(channel, reply.embed, &reply.components).await;
	/// ```
	pub async fn send_embed(
		&self,
		channel: ChannelId,
		embed: Embed,
		components: &[Component],
	) -> Option<MessageRef> {
		match self.post(channel, embed, components).await {
			Delivery::Done(sent) => sent,
			Delivery::Rejected | Delivery::Failed => None,
		}
	}

	/// 送信済みのメッセージのボタンを差し替える (本文は変えない)。空の並びならボタンを外す。
	///
	/// - `SEND_TIMEOUT` を過ぎたら false
	///
	/// # 引数
	/// - `target`: 差し替えるメッセージ
	/// - `components`: 新しいボタン
	///
	/// # 戻り値
	/// 差し替えられたら true。失敗 (削除済みなど) は debug のログだけ残して false
	///
	/// # 呼び出し例
	/// ```ignore
	/// notifier.set_components(target, &disabled).await;
	/// ```
	pub async fn set_components(&self, target: MessageRef, components: &[Component]) -> bool {
		let request = self
			.http
			.update_message(target.channel, target.message)
			.components(Some(components));
		let Some(result) = within_send_timeout(request).await else {
			tracing::debug!(
				channel = target.channel.get(),
				message = target.message.get(),
				"ボタンの差し替えが上限時間を過ぎました"
			);
			return false;
		};
		match result {
			Ok(_) => true,
			Err(error) => {
				tracing::debug!(
					channel = target.channel.get(),
					message = target.message.get(),
					%error,
					"ボタンを差し替えられませんでした"
				);
				false
			}
		}
	}

	/// Embed とボタンを送り、結果を分類する。失敗は warn のログを残す。
	///
	/// - 送信と応答の本文の受信をまとめて `SEND_TIMEOUT` で打ち切る (過ぎたら `Failed`)
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `embed`: 本文
	/// - `components`: ボタン (空なら付けない)
	///
	/// # 戻り値
	/// 届いたら送ったメッセージの場所を持つ `Done`。中身を拒まれたら `Rejected`、それ以外の失敗は `Failed`
	///
	/// # 呼び出し例
	/// ```ignore
	/// match self.post(channel, embed, &[]).await { Delivery::Done(sent) => sent, _ => None }
	/// ```
	async fn post(&self, channel: ChannelId, embed: Embed, components: &[Component]) -> Delivery {
		let embeds = [embed];
		let mut request = self.http.create_message(channel).embeds(&embeds);
		if !components.is_empty() {
			request = request.components(components);
		}
		let sent = within_send_timeout(async {
			match request.await {
				Ok(response) => Ok(response.model().await),
				Err(error) => Err(error),
			}
		})
		.await;
		let Some(sent) = sent else {
			tracing::warn!(
				channel = channel.get(),
				"メッセージの送信が上限時間を過ぎました"
			);
			return Delivery::Failed;
		};
		let model = match sent {
			Ok(model) => model,
			Err(error) => {
				tracing::warn!(channel = channel.get(), %error, "メッセージを送れませんでした");
				return classify(&error);
			}
		};
		match model {
			Ok(message) => {
				let sent = MessageRef {
					channel,
					message: message.id,
				};
				let [embed] = embeds;
				self.watch_image(sent, embed);
				Delivery::Done(Some(sent))
			}
			Err(error) => {
				tracing::warn!(channel = channel.get(), %error, "送ったメッセージの応答を読めませんでした");
				Delivery::Failed
			}
		}
	}

	/// 送信済みのメッセージの Embed を書き換え、結果を分類する。失敗は warn のログを残す。
	///
	/// - `SEND_TIMEOUT` を過ぎたら `Failed`
	///
	/// # 引数
	/// - `target`: 書き換えるメッセージ
	/// - `embed`: 新しい本文
	///
	/// # 戻り値
	/// 書き換えたら `Done(None)`。中身を拒まれたら `Rejected`、それ以外の失敗は `Failed`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let edited = matches!(self.patch(target, embed).await, Delivery::Done(_));
	/// ```
	async fn patch(&self, target: MessageRef, embed: Embed) -> Delivery {
		let embeds = [embed];
		let request = self
			.http
			.update_message(target.channel, target.message)
			.embeds(Some(&embeds));
		let Some(result) = within_send_timeout(request).await else {
			tracing::warn!(
				channel = target.channel.get(),
				message = target.message.get(),
				"メッセージの編集が上限時間を過ぎました"
			);
			return Delivery::Failed;
		};
		match result {
			Ok(_) => {
				let [embed] = embeds;
				self.watch_image(target, embed);
				Delivery::Done(None)
			}
			Err(error) => {
				tracing::warn!(
					channel = target.channel.get(),
					message = target.message.get(),
					%error,
					"メッセージを編集できませんでした"
				);
				classify(&error)
			}
		}
	}

	/// 画像の付いた Embed を届けたメッセージについて、画像の取り直しの見張りを別のタスクで始める。
	///
	/// - 画像が無い Embed と、`ui.image_recheck_secs` が 0 のときは何もしない
	/// - 待たずに戻る (送信の流れを止めない)
	///
	/// # 引数
	/// - `target`: 届けたメッセージ
	/// - `embed`: 届けた Embed
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.watch_image(sent, embed);
	/// ```
	fn watch_image(&self, target: MessageRef, embed: Embed) {
		if embed.image.is_none() || self.ui.image_recheck_secs == 0 {
			return;
		}
		let delay = Duration::from_secs(self.ui.image_recheck_secs);
		tokio::spawn(recheck_image(Arc::clone(&self.http), target, embed, delay));
	}
}

/// メッセージを読み直し、その Embed の一覧を返す。
///
/// - `SEND_TIMEOUT` で打ち切る。失敗は debug のログだけ残す
///
/// # 引数
/// - `http`: Discord の HTTP クライアント
/// - `target`: 読むメッセージ
///
/// # 戻り値
/// メッセージの Embed の一覧。読めなければ None
///
/// # 呼び出し例
/// ```ignore
/// let Some(current) = fetch_embeds(&http, target).await else { return };
/// ```
async fn fetch_embeds(http: &Client, target: MessageRef) -> Option<Vec<Embed>> {
	let fetched = within_send_timeout(async {
		match http.message(target.channel, target.message).await {
			Ok(response) => response.model().await.map_err(|error| error.to_string()),
			Err(error) => Err(error.to_string()),
		}
	})
	.await;
	match fetched {
		Some(Ok(message)) => Some(message.embeds),
		Some(Err(error)) => {
			tracing::debug!(
				channel = target.channel.get(),
				message = target.message.get(),
				%error,
				"画像を確かめるためにメッセージを読めませんでした"
			);
			None
		}
		None => {
			tracing::debug!(
				channel = target.channel.get(),
				message = target.message.get(),
				"画像を確かめるためのメッセージの読み込みが上限時間を過ぎました"
			);
			None
		}
	}
}

/// 送った Embed の画像を Discord が取れていなければ、同じ Embed で 1 回だけ編集し直す。
///
/// - `delay` 待ってからメッセージを読み、`needs_image_retry` が true なら編集し直す。
///   編集の後にもう一度 `delay` 待って読み、取り直せたかをログに残す (それ以上はやり直さない)
/// - メッセージが別の内容に書き換わっていたら (画像の URL が違う) 何もしない
/// - 失敗 (削除済み、通信の失敗など) はログだけ残して終わる
///
/// # 引数
/// - `http`: Discord の HTTP クライアント
/// - `target`: 確かめるメッセージ
/// - `embed`: 届けた Embed (編集し直すときにそのまま送る)
/// - `delay`: 届けてから確かめるまでの待ち
///
/// # 呼び出し例
/// ```ignore
/// tokio::spawn(recheck_image(Arc::clone(&self.http), sent, embed, delay));
/// ```
async fn recheck_image(http: Arc<Client>, target: MessageRef, embed: Embed, delay: Duration) {
	tokio::time::sleep(delay).await;
	let Some(current) = fetch_embeds(&http, target).await else {
		return;
	};
	if !needs_image_retry(&embed, &current) {
		return;
	}
	tracing::info!(
		channel = target.channel.get(),
		message = target.message.get(),
		"Discord がカードの画像を取れなかったため、編集し直して取り直させます"
	);
	let embeds = [embed];
	let request = http
		.update_message(target.channel, target.message)
		.embeds(Some(&embeds));
	match within_send_timeout(request).await {
		Some(Ok(_)) => {}
		Some(Err(error)) => {
			tracing::warn!(
				channel = target.channel.get(),
				message = target.message.get(),
				%error,
				"画像を取り直すための編集ができませんでした"
			);
			return;
		}
		None => {
			tracing::warn!(
				channel = target.channel.get(),
				message = target.message.get(),
				"画像を取り直すための編集が上限時間を過ぎました"
			);
			return;
		}
	}
	tokio::time::sleep(delay).await;
	let Some(current) = fetch_embeds(&http, target).await else {
		return;
	};
	let [embed] = embeds;
	if needs_image_retry(&embed, &current) {
		tracing::warn!(
			channel = target.channel.get(),
			message = target.message.get(),
			"編集し直してもカードの画像を取れませんでした"
		);
	} else {
		tracing::info!(
			channel = target.channel.get(),
			message = target.message.get(),
			"カードの画像を取り直せました"
		);
	}
}

/// 届けた Embed の画像を、Discord が取れなかったか。
///
/// - 今のメッセージの最初の Embed の画像の URL が、届けた画像の URL と同じで、幅と高さがともに 0 (または無い) なら true
/// - 届けた Embed に画像が無い、今のメッセージに Embed や画像が無い、URL が違う (別の内容に書き換わった) なら false
///
/// # 引数
/// - `sent`: 届けた Embed
/// - `current`: 今のメッセージの Embed の一覧
///
/// # 戻り値
/// 同じ画像を取れていなければ true
///
/// # 呼び出し例
/// ```ignore
/// if needs_image_retry(&embed, &message.embeds) { /* 編集し直す */ }
/// ```
pub fn needs_image_retry(sent: &Embed, current: &[Embed]) -> bool {
	let Some(sent_image) = &sent.image else {
		return false;
	};
	let Some(image) = current.first().and_then(|embed| embed.image.as_ref()) else {
		return false;
	};
	image.url == sent_image.url && image.width.unwrap_or(0) == 0 && image.height.unwrap_or(0) == 0
}

/// Discord の応答の状態が、中身を拒んだもの (簡易表示で送り直す価値がある) か。
///
/// - 400 (Invalid Form Body など、中身の検証のエラー) だけを拒否とみなす。
///   403 (権限なし) や 404 (チャンネルやメッセージが無い) は中身を変えても通らないため、送り直さない
///
/// # 引数
/// - `status`: 応答の状態
///
/// # 戻り値
/// 中身を拒んだものなら true
///
/// # 呼び出し例
/// ```ignore
/// if is_content_rejection(status) { /* 簡易表示で送り直す */ }
/// ```
pub fn is_content_rejection(status: StatusCode) -> bool {
	status == StatusCode::BAD_REQUEST
}

/// HTTP のエラーを、中身を拒まれたか (400、送る前の検査の失敗) で分ける。
///
/// # 引数
/// - `error`: twilight-http のエラー
///
/// # 戻り値
/// 中身を拒まれたなら `Rejected`、それ以外は `Failed`
///
/// # 呼び出し例
/// ```ignore
/// Err(error) => return classify(&error),
/// ```
fn classify(error: &HttpError) -> Delivery {
	match error.kind() {
		ErrorType::Response { status, .. } if is_content_rejection(*status) => Delivery::Rejected,
		ErrorType::Validation => Delivery::Rejected,
		_ => Delivery::Failed,
	}
}

#[async_trait]
impl Notifier for DiscordNotifier {
	/// 通知を Embed にして送る。カードを拒まれたら簡易表示で送り直す。
	///
	/// - 文面の言語はチャンネルからキャッシュで引く (`send_in` に None を渡すのと同じ)
	///
	/// # 引数
	/// - `channel`: 送り先のテキストチャンネル
	/// - `notice`: 通知
	///
	/// # 戻り値
	/// 送ったメッセージの場所。失敗したら None
	///
	/// # 呼び出し例
	/// ```ignore
	/// let sent = notifier.send(channel, notice).await;
	/// ```
	async fn send(&self, channel: ChannelId, notice: Notice) -> Option<MessageRef> {
		self.send_in(None, channel, notice).await
	}

	/// 送信済みのメッセージを通知の Embed に書き換える。カードを拒まれたら簡易表示に書き換える。
	///
	/// # 引数
	/// - `target`: 書き換えるメッセージ
	/// - `notice`: 通知
	///
	/// # 戻り値
	/// 編集できたら true。失敗したら false
	///
	/// # 呼び出し例
	/// ```ignore
	/// let edited = notifier.edit(target, notice).await;
	/// ```
	async fn edit(&self, target: MessageRef, notice: Notice) -> bool {
		match self
			.patch(target, self.embed(None, target.channel, &notice))
			.await
		{
			Delivery::Done(_) => true,
			Delivery::Rejected => match self.fallback(None, target.channel, &notice) {
				Some(fallback) => {
					tracing::warn!(
						key = notice.key,
						"カードを拒まれたため簡易表示に書き換えます"
					);
					matches!(self.patch(target, fallback).await, Delivery::Done(_))
				}
				None => false,
			},
			Delivery::Failed => false,
		}
	}
}

#[cfg(test)]
mod tests {
	use std::path::Path;

	use twilight_model::channel::message::embed::EmbedImage;

	use super::*;
	use crate::config::Config;
	use crate::lang::Lang;

	/// キャッシュにチャンネルが無くても (`GuildCreate` の前)、渡したサーバーの言語で文面を作ること。
	///
	/// - HTTP のクライアントを作るのに tokio のランタイムが要る (送信はしない)
	#[tokio::test]
	async fn messages_follow_given_guild_without_cache() {
		let root = Path::new(env!("CARGO_MANIFEST_DIR"));
		let config = Config::load(&root.join("config.example.toml")).expect("見本の設定を読める");
		let catalog = Arc::new(MessageCatalog::load(&root.join("messages")).expect("文面を読める"));
		let guild = GuildId::new(1);
		let langs = Arc::new(GuildLangs::new(Lang::Ja, vec![(guild, Lang::En)]));
		let notifier = DiscordNotifier::new(
			Arc::new(Client::new(String::new())),
			Arc::new(DefaultInMemoryCache::new()),
			Arc::clone(&catalog),
			langs,
			config.ui,
			config.bot.prefix,
		);
		let channel = ChannelId::new(2);
		assert!(std::ptr::eq(
			notifier.messages_for(Some(guild), channel),
			catalog.get(Lang::En)
		));
		// サーバーを渡さなければキャッシュで引き、引けなければ既定の言語
		assert!(std::ptr::eq(
			notifier.messages_for(None, channel),
			catalog.get(Lang::Ja)
		));
	}

	/// 試験用の Embed。`image` があれば、その URL と大きさの画像を付ける。
	fn embed_with(image: Option<(&str, Option<u64>, Option<u64>)>) -> Embed {
		Embed {
			author: None,
			color: None,
			description: None,
			fields: Vec::new(),
			flags: None,
			footer: None,
			image: image.map(|(url, width, height)| EmbedImage {
				height,
				proxy_url: None,
				url: url.to_owned(),
				width,
				content_type: None,
				placeholder: None,
				placeholder_version: None,
				flags: None,
			}),
			kind: "rich".to_owned(),
			provider: None,
			thumbnail: None,
			timestamp: None,
			title: Some("t".to_owned()),
			url: None,
			video: None,
		}
	}

	/// 同じ画像の幅と高さが 0 (または無い) ときだけ取り直す。
	#[test]
	fn image_retry_only_when_same_image_failed() {
		const URL: &str = "https://img.invalid/a.jpg";
		let sent = embed_with(Some((URL, None, None)));
		assert!(needs_image_retry(
			&sent,
			&[embed_with(Some((URL, Some(0), Some(0))))]
		));
		assert!(needs_image_retry(
			&sent,
			&[embed_with(Some((URL, None, None)))]
		));
		// 取れていれば取り直さない
		assert!(!needs_image_retry(
			&sent,
			&[embed_with(Some((URL, Some(1280), Some(720))))]
		));
		// 別の内容に書き換わっていたら触らない
		assert!(!needs_image_retry(
			&sent,
			&[embed_with(Some((
				"https://img.invalid/b.jpg",
				Some(0),
				Some(0)
			)))]
		));
		assert!(!needs_image_retry(&sent, &[embed_with(None)]));
		assert!(!needs_image_retry(&sent, &[]));
		// 画像を送っていなければ取り直さない
		assert!(!needs_image_retry(
			&embed_with(None),
			&[embed_with(Some((URL, Some(0), Some(0))))]
		));
	}
}

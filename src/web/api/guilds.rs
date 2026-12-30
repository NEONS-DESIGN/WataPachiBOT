//! サーバーの一覧、キュー、履歴、設定と、再生の操作。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use twilight_model::channel::ChannelType;

use super::{blocking, ApiError, ApiResult, Body};
use crate::commands::admin::apply_setting;
use crate::commands::SettingCommand;
use crate::db::settings::{self, ALONE_TIMEOUT_MIN_SECS, PLAYLIST_LIMIT_MIN, QUEUE_LIMIT_MIN};
use crate::db::{history, queue, DbError};
use crate::domain::{ChannelId, GuildId, UserId};
use crate::gateway::cache_view::listeners_in_channel;
use crate::guild::message::{GuildMessage, GuildSnapshot, OpOutcome, Operation};
use crate::guild::notifier::Notice;
use crate::guild::state::PlayerState;
use crate::guild::{keys, web_keys};
use crate::lang::Lang;
use crate::web::listener::Peer;
use crate::web::snapshots::Reading;
use crate::web::WebState;

/// 一覧の 1 ページの件数。
const PAGE: u32 = 50;
/// 操作の返事を待つ上限。要求の処理の上限より短くし、返事が無いことを文で返す
const OPERATE_LIMIT: Duration = Duration::from_secs(12);
/// 音量の百分率に直すときに掛ける数。
const PERCENT: f32 = 100.0;

/// 経路の ID が、Bot の入っているサーバーのものか確かめる。
fn known_guild(state: &WebState, id: &str) -> Result<GuildId, ApiError> {
	id.parse()
		.ok()
		.and_then(GuildId::new_checked)
		.filter(|guild| state.cache.guild(*guild).is_some())
		.ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "サーバーがありません"))
}

/// DB から読む。
async fn read<T: Send + 'static>(
	state: &WebState,
	f: impl FnOnce(&crate::db::Connection) -> Result<T, DbError> + Send + 'static,
) -> Result<T, ApiError> {
	state
		.db
		.reader
		.read(f)
		.await
		.map_err(|error| ApiError::internal(&error, "データベースを読めません"))
}

/// チャンネルの名前。キャッシュに無ければ ID。
fn channel_name(state: &WebState, channel: ChannelId) -> String {
	state
		.cache
		.channel(channel)
		.and_then(|found| found.name.clone())
		.unwrap_or_else(|| channel.to_string())
}

/// 利用者の名前。キャッシュに無ければ None。
fn user_name(state: &WebState, user: UserId) -> Option<String> {
	state.cache.user(user).map(|found| {
		found
			.global_name
			.clone()
			.unwrap_or_else(|| found.name.clone())
	})
}

/// 再生の段階の名前 (画面が表示と操作の可否を決める)。
fn state_name(state: PlayerState) -> &'static str {
	match state {
		PlayerState::Idle => "idle",
		PlayerState::Connecting => "connecting",
		PlayerState::Preparing => "preparing",
		PlayerState::Playing => "playing",
		PlayerState::Paused => "paused",
		PlayerState::Recovering => "recovering",
	}
}

/// 操作の結果の通知を、画面の文にする。
fn describe(state: &WebState, notice: &Notice) -> String {
	screen_text(notice, |channel| channel_name(state, channel)).unwrap_or_else(|| {
		tracing::warn!(key = notice.key, "管理画面に文の無い結果");
		"操作の結果を表示できません。状態を確かめてください".to_owned()
	})
}

/// 画面の操作が返す通知の文。文の無い通知なら None。
///
/// - Discord の文面と違い、チャンネルは名前で、強調の記号は付けずに書く
///
/// # 引数
/// - `notice`: 操作の結果の通知
/// - `channel_name`: チャンネルの名前を引く関数
///
/// # 例
/// `let text = screen_text(&notice, |channel| channel.to_string());`
fn screen_text(notice: &Notice, channel_name: impl Fn(ChannelId) -> String) -> Option<String> {
	let arg = |name: &str| {
		notice
			.args
			.iter()
			.find(|(key, _)| *key == name)
			.map(|(_, value)| value.as_str())
			.unwrap_or_default()
	};
	let text = match notice.key {
		web_keys::ACCEPTED => "受け付けました",
		web_keys::JOINED => "参加しました。キューの先頭の曲を準備しています",
		web_keys::ALREADY_CONNECTED => "既に通話に接続しています",
		web_keys::TRACK_GONE => "この曲は、もうキューにありません",
		keys::PAUSED => "一時停止しました",
		keys::RESUMED => "再開しました",
		keys::SKIPPED => return Some(format!("スキップしました: {}", arg(keys::ARG_TITLE))),
		keys::LEFT => "退出しました",
		keys::MOVED => {
			let channel = arg(keys::ARG_CHANNEL)
				.trim_start_matches("<#")
				.trim_end_matches('>')
				.parse()
				.ok()
				.and_then(ChannelId::new_checked)
				.map(channel_name)
				.unwrap_or_default();
			return Some(format!("移動しました: {channel}"));
		}
		keys::REJOINED => "再参加しました。続きから再生します",
		keys::VOLUME => return Some(format!("音量を {}% にしました", arg(keys::ARG_PERCENT))),
		keys::LOOP_ON => "ループを入れました",
		keys::LOOP_OFF => "ループを切りました",
		keys::CLEARED => {
			return Some(format!(
				"キューから {} 曲を消しました",
				arg(keys::ARG_COUNT)
			))
		}
		keys::SHUFFLED => "キューをシャッフルしました",
		keys::ALREADY_PAUSED => "既に一時停止しています",
		keys::NOT_PAUSED => "一時停止していません",
		keys::NOTHING_PLAYING => "再生中の曲がありません",
		keys::NOT_CONNECTED => "通話に接続していません",
		keys::SAME_CHANNEL => "既に同じ通話に居ます",
		keys::QUEUE_EMPTY => "キューに曲がありません",
		keys::RECOVERING => "接続を回復しています。終わってから操作してください",
		keys::VOLUME_OUT_OF_RANGE => {
			return Some(format!(
				"音量は {} から {} の間で指定してください",
				arg(keys::ARG_MIN),
				arg(keys::ARG_MAX)
			))
		}
		keys::AUDIO_FAILED => "音声の操作に失敗しました",
		keys::SAVE_FAILED => "データベースに保存できませんでした",
		keys::CONNECT_FAILED => "通話に接続できませんでした",
		keys::REJOIN_FAILED => "再参加できませんでした。キューは残っています",
		keys::VOICE_FULL => "通話が満員です",
		keys::VOICE_NO_PERMISSION => "この通話に入る権限 (見る・接続・発言) が足りません",
		_ => return None,
	};
	Some(text.to_owned())
}

/// サーバーの再生に関わる、DB の値。
struct Stored {
	queue: u32,
	volume: f32,
	loop_enabled: bool,
}

/// 状態の写しを画面に渡す形にする。
fn snapshot_json(state: &WebState, snapshot: &GuildSnapshot) -> Value {
	json!({
		"state": state_name(snapshot.state),
		"voice": snapshot.voice.map(|channel| json!({
			"id": channel.to_string(),
			"name": channel_name(state, channel),
			"listeners": listeners_in_channel(&state.cache, channel, state.bot_id),
		})),
		"lingering": snapshot.lingering,
		"track": snapshot.track.as_ref().map(|track| json!({
			"title": track.title,
			"duration_secs": track.duration_s,
			"position_secs": track.position.as_secs(),
			"started": track.started,
		})),
		"last_result": snapshot.last_result.as_ref().map(|late| json!({
			"at": late.at,
			"ok": late.ok,
			"message": describe(state, &late.notice),
		})),
	})
}

/// Bot の様子と、入っているサーバーの一覧を返す。
pub(super) async fn overview(State(state): State<Arc<WebState>>) -> ApiResult {
	let mut names: Vec<(GuildId, String)> = state
		.cache
		.iter()
		.guilds()
		.map(|guild| (guild.id(), guild.name().to_owned()))
		.collect();
	names.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
	let ids: Vec<GuildId> = names.iter().map(|(id, _)| *id).collect();
	let config = Arc::clone(&state.config);
	let wanted = ids.clone();
	let mut stored: HashMap<GuildId, Stored> = read(&state, move |c| {
		wanted
			.into_iter()
			.map(|guild| {
				let own = settings::load_bounded(c, guild, &config.defaults, &config.limits)?;
				let stored = Stored {
					queue: queue::count(c, guild)?,
					volume: own.volume,
					loop_enabled: own.loop_enabled,
				};
				Ok((guild, stored))
			})
			.collect()
	})
	.await?;
	let readings = state.snapshots.read(&state.registry, &ids).await;
	let guilds: Vec<Value> = names
		.into_iter()
		.map(|(guild, name)| {
			let mut found = match readings.get(&guild) {
				Some(Reading::Ready(snapshot)) => snapshot_json(&state, snapshot),
				Some(Reading::Busy) => json!({ "state": "busy" }),
				Some(Reading::Idle) | None => json!({ "state": state_name(PlayerState::Idle) }),
			};
			found["id"] = Value::from(guild.to_string());
			found["name"] = Value::from(name);
			if let Some(stored) = stored.remove(&guild) {
				found["queue"] = Value::from(stored.queue);
				found["volume_percent"] = Value::from((stored.volume * PERCENT).round() as u32);
				found["loop"] = Value::from(stored.loop_enabled);
			}
			found
		})
		.collect();
	let shared = Arc::clone(&state);
	let (unapplied, rollback) = blocking("設定の状態を読めません", move || {
		(
			shared.editor.has_unapplied(),
			shared.editor.guard().rollback(),
		)
	})
	.await
	.unwrap_or_default();
	Ok(Json(json!({
		"version": env!("CARGO_PKG_VERSION"),
		"uptime_secs": state.started.elapsed().as_secs(),
		"connected": state.probe.connected(),
		"accepting": state.probe.accepting(),
		"can_restart": state.restart.is_some(),
		"unapplied": unapplied,
		"rollback": rollback.map(|rollback| json!({
			"at": rollback.at,
			"reason": rollback.reason,
		})),
		"guilds": guilds,
	})))
}

/// 一覧の位置。
#[derive(Deserialize)]
pub(super) struct PageQuery {
	#[serde(default)]
	offset: u32,
}

/// キューの一覧を返す。
pub(super) async fn queue(
	State(state): State<Arc<WebState>>,
	Path(guild): Path<String>,
	Query(page): Query<PageQuery>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	let (total, items) = read(&state, move |c| {
		Ok((
			queue::count(c, guild)?,
			queue::list(c, guild, page.offset, PAGE)?,
		))
	})
	.await?;
	let items: Vec<Value> = items
		.into_iter()
		.map(|row| {
			json!({
				"id": row.id.to_string(),
				"title": row.item.title,
				"duration_secs": row.item.duration_s,
				"requester": user_name(&state, row.item.requester_id),
			})
		})
		.collect();
	Ok(Json(
		json!({ "total": total, "offset": page.offset, "page": PAGE, "items": items }),
	))
}

/// 再生履歴を新しい順に返す。
pub(super) async fn history(
	State(state): State<Arc<WebState>>,
	Path(guild): Path<String>,
	Query(page): Query<PageQuery>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	let (total, items) = read(&state, move |c| {
		Ok((
			history::count(c, guild)?,
			history::list(c, guild, page.offset, PAGE)?,
		))
	})
	.await?;
	let items: Vec<Value> = items
		.into_iter()
		.map(|entry| {
			json!({
				"title": entry.item.title,
				"duration_secs": entry.item.duration_s,
				"requester": user_name(&state, entry.item.requester_id),
				"played_at": entry.played_at,
			})
		})
		.collect();
	Ok(Json(
		json!({ "total": total, "offset": page.offset, "page": PAGE, "items": items }),
	))
}

/// 通話に入れるチャンネルの種類か。
fn is_voice(kind: ChannelType) -> bool {
	kind == ChannelType::GuildVoice
}

/// 通知を送れるチャンネルの種類か (ボイスチャンネルに付いているチャットを含む)。
fn is_text(kind: ChannelType) -> bool {
	matches!(
		kind,
		ChannelType::GuildText | ChannelType::GuildAnnouncement | ChannelType::GuildVoice
	)
}

/// サーバーのチャンネルの種類。別のサーバーのもの、キャッシュに無いものは None。
fn channel_kind(state: &WebState, guild: GuildId, channel: ChannelId) -> Option<ChannelType> {
	state
		.cache
		.channel(channel)
		.filter(|found| found.guild_id == Some(guild))
		.map(|found| found.kind)
}

/// 参加と移動の行き先の候補を返す。
pub(super) async fn channels(
	State(state): State<Arc<WebState>>,
	Path(guild): Path<String>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	// チャンネルを引く前に一覧のロックを手放す
	let ids: Vec<ChannelId> = state
		.cache
		.guild_channels(guild)
		.map(|found| found.iter().copied().collect())
		.unwrap_or_default();
	let mut found: Vec<(i32, ChannelId, ChannelType, String)> = ids
		.into_iter()
		.filter_map(|id| {
			let channel = state.cache.channel(id)?;
			Some((
				channel.position.unwrap_or_default(),
				id,
				channel.kind,
				channel.name.clone().unwrap_or_default(),
			))
		})
		.collect();
	found.sort_by_key(|(position, id, _, _)| (*position, *id));
	let pick = |wanted: fn(ChannelType) -> bool| -> Vec<Value> {
		found
			.iter()
			.filter(|(_, _, kind, _)| wanted(*kind))
			.map(|(_, id, kind, name)| {
				let mut channel = json!({
					"id": id.to_string(),
					"name": name,
					"voice": is_voice(*kind),
				});
				if is_voice(*kind) {
					channel["listeners"] =
						Value::from(listeners_in_channel(&state.cache, *id, state.bot_id));
				}
				channel
			})
			.collect()
	};
	Ok(Json(
		json!({ "voice": pick(is_voice), "text": pick(is_text) }),
	))
}

/// サーバーの設定を返す。
pub(super) async fn settings(
	State(state): State<Arc<WebState>>,
	Path(guild): Path<String>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	let config = Arc::clone(&state.config);
	let (own, admins) = read(&state, move |c| {
		Ok((
			settings::load_bounded(c, guild, &config.defaults, &config.limits)?,
			settings::list_admins(c, guild)?,
		))
	})
	.await?;
	let limits = &state.config.limits;
	let admins: Vec<Value> = admins
		.into_iter()
		.map(|user| json!({ "id": user.to_string(), "name": user_name(&state, user) }))
		.collect();
	Ok(Json(json!({
		"queue_limit": own.queue_limit,
		"queue_limit_max": limits.queue_limit_max,
		"playlist_limit": own.playlist_limit,
		"playlist_limit_max": limits.playlist_limit_max,
		"alone_timeout_secs": own.alone_timeout_secs,
		"alone_timeout_max_secs": limits.alone_timeout_max_secs,
		"lang": state.langs.get(Some(guild)).code(),
		"admins": admins,
	})))
}

/// サーバーの設定の変更。
#[derive(Debug, Deserialize)]
#[serde(tag = "item", content = "value", rename_all = "snake_case")]
pub(super) enum SettingBody {
	QueueLimit(u32),
	PlaylistLimit(u32),
	AloneTimeoutSecs(u32),
	Lang(String),
	/// 管理者にする利用者の ID
	AdminAdd(UserId),
	AdminRemove(UserId),
}

impl SettingBody {
	/// 操作の記録に残す内容。
	fn label(&self) -> String {
		match self {
			Self::QueueLimit(value) => format!("キューの最大曲数: {value}"),
			Self::PlaylistLimit(value) => format!("プレイリストから追加する曲数: {value}"),
			Self::AloneTimeoutSecs(value) => format!("自動退出までの秒数: {value}"),
			Self::Lang(value) => format!("表示言語: {value}"),
			Self::AdminAdd(user) => format!("Bot 管理者に追加: {user}"),
			Self::AdminRemove(user) => format!("Bot 管理者から外す: {user}"),
		}
	}
}

/// 範囲の外なら断る。
fn in_range(value: u32, min: u32, max: u32) -> Result<u32, ApiError> {
	if (min..=max).contains(&value) {
		Ok(value)
	} else {
		Err(ApiError::new(
			StatusCode::UNPROCESSABLE_ENTITY,
			format!("{min} から {max} の間で指定してください"),
		))
	}
}

/// サーバーの設定を変える。再起動なしで効く。
pub(super) async fn change_setting(
	State(state): State<Arc<WebState>>,
	Extension(Peer(peer)): Extension<Peer>,
	Path(guild): Path<String>,
	Body(body): Body<SettingBody>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	let limits = &state.config.limits;
	let command = match &body {
		SettingBody::QueueLimit(value) => {
			SettingCommand::QueueLimit(in_range(*value, QUEUE_LIMIT_MIN, limits.queue_limit_max)?)
		}
		SettingBody::PlaylistLimit(value) => SettingCommand::PlaylistLimit(in_range(
			*value,
			PLAYLIST_LIMIT_MIN,
			limits.playlist_limit_max,
		)?),
		SettingBody::AloneTimeoutSecs(value) => SettingCommand::AutoLeave(in_range(
			*value,
			ALONE_TIMEOUT_MIN_SECS,
			limits.alone_timeout_max_secs,
		)?),
		SettingBody::Lang(code) => SettingCommand::Lang(Lang::parse(code).ok_or_else(|| {
			ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, "対応していない言語です")
		})?),
		SettingBody::AdminAdd(user) => SettingCommand::AdminAdd(*user),
		SettingBody::AdminRemove(user) => SettingCommand::AdminRemove(*user),
	};
	let applied = apply_setting(&state.db, &state.registry, &state.langs, guild, &command).await;
	state
		.audit
		.record(
			peer,
			"サーバーの設定の変更",
			&guild.to_string(),
			applied.is_ok(),
			&body.label(),
		)
		.await;
	applied.map_err(|error| ApiError::internal(&error, "設定を保存できません"))?;
	Ok(Json(json!({ "message": "保存しました" })))
}

/// 再生の操作の要求。
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum OperateBody {
	Pause,
	Resume,
	Skip,
	Volume { percent: u16 },
	Loop,
	Shuffle,
	Clear,
	Remove { id: String },
	Rejoin,
	Move { voice: ChannelId },
	Leave { keep_queue: bool },
	Join { voice: ChannelId, text: ChannelId },
}

impl OperateBody {
	/// 操作の記録に残す名前。
	fn label(&self) -> String {
		let label = match self {
			Self::Pause => "一時停止",
			Self::Resume => "再開",
			Self::Skip => "スキップ",
			Self::Volume { percent } => return format!("音量 {percent}%"),
			Self::Loop => "ループの切り替え",
			Self::Shuffle => "シャッフル",
			Self::Clear => "キューをすべて削除",
			Self::Remove { .. } => "キューの曲を削除",
			Self::Rejoin => "再参加",
			Self::Move { .. } => "移動",
			Self::Leave { keep_queue: true } => "退出 (キューを残す)",
			Self::Leave { keep_queue: false } => "退出 (キューも消す)",
			Self::Join { .. } => "参加",
		};
		label.to_owned()
	}

	/// 行き先を確かめ、アクターへの操作にする。
	async fn into_operation(self, state: &WebState, guild: GuildId) -> Result<Operation, ApiError> {
		Ok(match self {
			Self::Pause => Operation::Pause,
			Self::Resume => Operation::Resume,
			Self::Skip => Operation::Skip,
			Self::Volume { percent } => Operation::SetVolume { percent },
			Self::Loop => Operation::ToggleLoop,
			Self::Shuffle => Operation::Shuffle,
			Self::Clear => Operation::ClearQueue,
			Self::Remove { id } => Operation::RemoveTrack {
				id: id
					.parse()
					.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "曲の指定が違います"))?,
			},
			Self::Rejoin => Operation::Rejoin,
			Self::Move { voice } => {
				check_destination(state, guild, voice).await?;
				Operation::Move { voice }
			}
			Self::Leave { keep_queue } => Operation::Leave { keep_queue },
			Self::Join { voice, text } => {
				check_destination(state, guild, voice).await?;
				if !channel_kind(state, guild, text).is_some_and(is_text) {
					return Err(ApiError::new(
						StatusCode::UNPROCESSABLE_ENTITY,
						"通知先のチャンネルがありません",
					));
				}
				Operation::Join { voice, text }
			}
		})
	}
}

/// 参加と移動の行き先を確かめる。
///
/// - 聞き手の居ない通話は断る。自動退出が働き、キューが消えるため (自動退出を切ったサーバーでは許す)
async fn check_destination(
	state: &WebState,
	guild: GuildId,
	voice: ChannelId,
) -> Result<(), ApiError> {
	if !channel_kind(state, guild, voice).is_some_and(is_voice) {
		return Err(ApiError::new(
			StatusCode::UNPROCESSABLE_ENTITY,
			"通話のチャンネルがありません",
		));
	}
	if listeners_in_channel(&state.cache, voice, state.bot_id) > 0 {
		return Ok(());
	}
	let config = Arc::clone(&state.config);
	let own = read(state, move |c| {
		settings::load_bounded(c, guild, &config.defaults, &config.limits)
	})
	.await?;
	if own.alone_timeout_secs == 0 {
		return Ok(());
	}
	Err(ApiError::new(
		StatusCode::UNPROCESSABLE_ENTITY,
		"誰も居ない通話には入れません (自動退出でキューが消えるため)",
	))
}

/// 再生を操作する。
pub(super) async fn operate(
	State(state): State<Arc<WebState>>,
	Extension(Peer(peer)): Extension<Peer>,
	Path(guild): Path<String>,
	Body(body): Body<OperateBody>,
) -> ApiResult {
	let guild = known_guild(&state, &guild)?;
	if !state.probe.accepting() {
		return Err(ApiError::new(
			StatusCode::SERVICE_UNAVAILABLE,
			"起動の準備中です。少し待ってから操作してください",
		));
	}
	let action = body.label();
	let result = send_operation(&state, guild, body).await;
	let (ok, detail) = match &result {
		Ok((outcome, message)) => (*outcome != OpOutcome::Rejected, message.clone()),
		Err(error) => (false, error.message.clone()),
	};
	state
		.audit
		.record(peer, &action, &guild.to_string(), ok, &detail)
		.await;
	let (outcome, message) = result?;
	let outcome = match outcome {
		OpOutcome::Done => "done",
		OpOutcome::Accepted => "accepted",
		OpOutcome::Rejected => "rejected",
	};
	Ok(Json(json!({ "outcome": outcome, "message": message })))
}

/// 操作をアクターへ送り、結果の種類と文を受け取る。
async fn send_operation(
	state: &WebState,
	guild: GuildId,
	body: OperateBody,
) -> Result<(OpOutcome, String), ApiError> {
	let operation = body.into_operation(state, guild).await?;
	let (reply, receiver) = oneshot::channel();
	state
		.registry
		.get_or_spawn(guild)
		.try_send(GuildMessage::Operate { operation, reply })
		.map_err(|_| {
			ApiError::new(
				StatusCode::SERVICE_UNAVAILABLE,
				"サーバーの処理が混み合っています。少し待ってから操作してください",
			)
		})?;
	match tokio::time::timeout(OPERATE_LIMIT, receiver).await {
		Ok(Ok(result)) => Ok((result.outcome, describe(state, &result.notice))),
		Ok(Err(_)) | Err(_) => Err(ApiError::new(
			StatusCode::GATEWAY_TIMEOUT,
			"結果を確認できません。状態の表示で確かめてください",
		)),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// 画面の操作が返す通知のキー。操作の結果のキーを足したら、ここにも足す。
	const RESULTS: [&str; 29] = [
		web_keys::ACCEPTED,
		web_keys::JOINED,
		web_keys::ALREADY_CONNECTED,
		web_keys::TRACK_GONE,
		keys::PAUSED,
		keys::RESUMED,
		keys::SKIPPED,
		keys::LEFT,
		keys::MOVED,
		keys::REJOINED,
		keys::VOLUME,
		keys::LOOP_ON,
		keys::LOOP_OFF,
		keys::CLEARED,
		keys::SHUFFLED,
		keys::ALREADY_PAUSED,
		keys::NOT_PAUSED,
		keys::NOTHING_PLAYING,
		keys::NOT_CONNECTED,
		keys::SAME_CHANNEL,
		keys::QUEUE_EMPTY,
		keys::RECOVERING,
		keys::VOLUME_OUT_OF_RANGE,
		keys::AUDIO_FAILED,
		keys::SAVE_FAILED,
		keys::CONNECT_FAILED,
		keys::REJOIN_FAILED,
		keys::VOICE_FULL,
		keys::VOICE_NO_PERMISSION,
	];

	fn text(key: &'static str, args: &[(&'static str, &str)]) -> Option<String> {
		let args = args
			.iter()
			.map(|(name, value)| (*name, (*value).to_owned()))
			.collect();
		screen_text(&Notice::text(key, args), |channel| format!("通話{channel}"))
	}

	#[test]
	fn every_operation_result_has_a_text() {
		for key in RESULTS {
			assert!(text(key, &[]).is_some(), "{key}");
		}
		assert_eq!(text(keys::PREPARING, &[]), None);
	}

	#[test]
	fn values_come_from_the_notice() {
		for (key, args, expected) in [
			(
				keys::VOLUME_OUT_OF_RANGE,
				&[(keys::ARG_MIN, "1"), (keys::ARG_MAX, "150")][..],
				"音量は 1 から 150 の間で指定してください",
			),
			(
				keys::MOVED,
				&[(keys::ARG_CHANNEL, "<#20>")],
				"移動しました: 通話20",
			),
			(
				keys::SKIPPED,
				&[(keys::ARG_TITLE, "曲")],
				"スキップしました: 曲",
			),
			(
				keys::VOLUME,
				&[(keys::ARG_PERCENT, "30")],
				"音量を 30% にしました",
			),
			(
				keys::CLEARED,
				&[(keys::ARG_COUNT, "3")],
				"キューから 3 曲を消しました",
			),
		] {
			assert_eq!(text(key, args).as_deref(), Some(expected));
		}
	}
}

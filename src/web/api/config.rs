//! 設定の閲覧、変更、履歴からの復元。
//! - ファイルを読み書きするため、専用のスレッドで行う

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{ApiError, ApiResult, Body};
use crate::web::config_edit::{Change, Changes, ConfigEditor, EditError};
use crate::web::listener::Peer;
use crate::web::schema::{Kind, ITEMS, SECTIONS};
use crate::web::WebState;

impl From<EditError> for ApiError {
	fn from(error: EditError) -> Self {
		let status = match &error {
			EditError::Stale => StatusCode::CONFLICT,
			EditError::ReadOnly(_) => StatusCode::FORBIDDEN,
			EditError::NoHistory => StatusCode::NOT_FOUND,
			EditError::Unknown(_) | EditError::Invalid { .. } => StatusCode::UNPROCESSABLE_ENTITY,
			EditError::Broken(_) => StatusCode::INTERNAL_SERVER_ERROR,
			EditError::Io(cause) => {
				tracing::error!(error = %cause, "管理画面: 設定ファイルを読み書きできません");
				StatusCode::INTERNAL_SERVER_ERROR
			}
		};
		let mut refused = Self::new(status, error.to_string());
		refused.key = error.key().map(str::to_owned);
		refused
	}
}

/// 変更の要求。
#[derive(Deserialize)]
pub(super) struct ChangeBody {
	hash: String,
	changes: Changes,
}

/// 履歴の要求。
#[derive(Deserialize)]
pub(super) struct HistoryBody {
	name: String,
	/// 復元のときに求める、画面が開いたときのハッシュ
	#[serde(default)]
	hash: String,
}

/// 書き換え役を専用のスレッドで使う。
async fn with_editor<T: Send + 'static>(
	state: &Arc<WebState>,
	work: impl FnOnce(&ConfigEditor) -> Result<T, EditError> + Send + 'static,
) -> Result<T, ApiError> {
	let state = Arc::clone(state);
	tokio::task::spawn_blocking(move || work(&state.editor))
		.await
		.map_err(|error| ApiError::internal(&error, "設定を扱えません"))?
		.map_err(ApiError::from)
}

/// 項目の種類を画面に渡す形にする。
fn kind_json(kind: Kind) -> Value {
	match kind {
		Kind::Int { min, max } => json!({ "type": "int", "min": min, "max": max }),
		Kind::Float { min, max } => json!({ "type": "float", "min": min, "max": max }),
		Kind::Bool => json!({ "type": "bool" }),
		Kind::Text => json!({ "type": "text" }),
		Kind::List => json!({ "type": "list" }),
		Kind::Choice(options) => json!({
			"type": "choice",
			"options": options
				.iter()
				.map(|(value, label)| json!({ "value": value, "label": label }))
				.collect::<Vec<_>>(),
		}),
	}
}

/// すべての項目の説明と今の値を返す。
pub(super) async fn view(State(state): State<Arc<WebState>>) -> ApiResult {
	let view = with_editor(&state, ConfigEditor::view).await?;
	let sections: Vec<Value> = SECTIONS
		.iter()
		.map(|section| {
			let prefix = format!("{}.", section.name);
			let items: Vec<Value> = ITEMS
				.iter()
				.zip(&view.items)
				.filter(|(item, _)| item.key.starts_with(&prefix))
				.map(|(item, now)| {
					json!({
						"key": item.key,
						"label": item.label,
						"help": item.help,
						"unit": item.unit,
						"kind": kind_json(item.kind),
						"value": now.value,
						"default": now.default,
						"editable": now.editable,
					})
				})
				.collect();
			json!({
				"name": section.name,
				"label": section.label,
				"advanced": section.advanced,
				"items": items,
			})
		})
		.collect();
	Ok(Json(json!({ "hash": view.hash, "sections": sections })))
}

/// 変更を確かめ、前後の値を返す。
pub(super) async fn preview(
	State(state): State<Arc<WebState>>,
	Body(body): Body<ChangeBody>,
) -> ApiResult {
	let changes = with_editor(&state, move |editor| {
		editor.preview(&body.hash, &body.changes)
	})
	.await?;
	Ok(Json(json!({ "changes": changes })))
}

/// 変更の内容を、操作の記録に残す 1 行にする。
fn describe_changes(changes: &[Change]) -> String {
	changes
		.iter()
		.map(|change| format!("{}: {} → {}", change.key, change.before, change.after))
		.collect::<Vec<_>>()
		.join("; ")
}

/// 保存の結果を記録して返す。
async fn saved(
	state: &WebState,
	peer: Peer,
	action: &str,
	target: &str,
	result: Result<Vec<Change>, ApiError>,
) -> ApiResult {
	match result {
		Ok(changes) => {
			state
				.audit
				.record(peer.0, action, target, true, &describe_changes(&changes))
				.await;
			Ok(Json(json!({ "changes": changes })))
		}
		Err(error) => {
			state
				.audit
				.record(peer.0, action, target, false, &error.message)
				.await;
			Err(error)
		}
	}
}

/// 変更を保存する。反映には再起動が要る。
pub(super) async fn save(
	State(state): State<Arc<WebState>>,
	Extension(peer): Extension<Peer>,
	Body(body): Body<ChangeBody>,
) -> ApiResult {
	let result = with_editor(&state, move |editor| editor.save(&body.hash, &body.changes)).await;
	saved(&state, peer, "設定の保存", "", result).await
}

/// 履歴の一覧を新しい順に返す。
pub(super) async fn history(State(state): State<Arc<WebState>>) -> ApiResult {
	let items = with_editor(&state, |editor| Ok(editor.guard().history().list())).await?;
	Ok(Json(json!({ "items": items })))
}

/// 履歴へ戻したときの前後の値を返す。
pub(super) async fn preview_restore(
	State(state): State<Arc<WebState>>,
	Body(body): Body<HistoryBody>,
) -> ApiResult {
	let changes = with_editor(&state, move |editor| editor.preview_restore(&body.name)).await?;
	Ok(Json(json!({ "changes": changes })))
}

/// 履歴の内容へ戻して保存する。反映には再起動が要る。
pub(super) async fn restore(
	State(state): State<Arc<WebState>>,
	Extension(peer): Extension<Peer>,
	Body(body): Body<HistoryBody>,
) -> ApiResult {
	let name = body.name.clone();
	let result = with_editor(&state, move |editor| editor.restore(&body.hash, &body.name)).await;
	saved(&state, peer, "設定の復元", &name, result).await
}

/// 前の設定へ戻した知らせを閉じる。
pub(super) async fn dismiss_rollback(State(state): State<Arc<WebState>>) -> ApiResult {
	with_editor(&state, |editor| {
		editor.guard().dismiss_rollback();
		Ok(())
	})
	.await?;
	Ok(Json(json!({})))
}

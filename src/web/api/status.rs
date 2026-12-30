//! Bot の状態と再起動。

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde_json::{json, Value};
use time::OffsetDateTime;

use super::{blocking, ApiError, ApiResult};
use crate::resolver::pool::WorkerState;
use crate::web::listener::Peer;
use crate::web::WebState;

/// 1 日の秒数。
const DAY_SECS: i64 = 24 * 60 * 60;

/// ワーカーの状態の表示の名前。
fn worker_label(state: WorkerState) -> &'static str {
	match state {
		WorkerState::Starting => "起動中",
		WorkerState::Idle => "待機中",
		WorkerState::Busy => "解析中",
		WorkerState::Replacing => "入れ替え中",
		WorkerState::Failed => "起動に失敗",
		WorkerState::Exited => "終了",
	}
}

/// Bot の状態を返す。
pub(super) async fn status(State(state): State<Arc<WebState>>) -> ApiResult {
	let workers: Vec<Value> = state
		.probe
		.workers()
		.await
		.into_iter()
		.map(|worker| {
			json!({
				"label": worker_label(worker),
				"ok": !matches!(worker, WorkerState::Failed | WorkerState::Exited),
			})
		})
		.collect();
	let days_left =
		(state.cert.not_after - OffsetDateTime::now_utc().unix_timestamp()).max(0) / DAY_SECS;
	let probe = Arc::clone(&state.probe);
	let yt_dlp = blocking("yt-dlp の版を読めません", move || {
		probe.yt_dlp_version()
	})
	.await
	.unwrap_or_default();
	Ok(Json(json!({
		"version": env!("CARGO_PKG_VERSION"),
		"uptime_secs": state.started.elapsed().as_secs(),
		"connected": state.probe.connected(),
		"accepting": state.probe.accepting(),
		"workers": workers,
		"paused_secs": state.probe.paused_for().map(|left| left.as_secs()),
		"yt_dlp": yt_dlp,
		"update_time": state.config.update.time,
		"cert_days_left": days_left,
		"cert_fingerprint": state.cert.fingerprint,
		"can_restart": state.restart.is_some(),
	})))
}

/// 再起動を頼む。返事の後に終了処理が始まる。
pub(super) async fn restart(
	State(state): State<Arc<WebState>>,
	Extension(Peer(peer)): Extension<Peer>,
) -> Result<StatusCode, ApiError> {
	let Some(restart) = &state.restart else {
		return Err(ApiError::new(
			StatusCode::CONFLICT,
			"起動スクリプト (tools/start.ps1) から起動していないため、画面からは再起動できません",
		));
	};
	state.audit.record(peer, "再起動", "", true, "").await;
	restart.send_replace(true);
	Ok(StatusCode::ACCEPTED)
}

//! 管理画面の要求の受け口。
//! - `/`・`/app.js`・`/app.css`・`/icon.svg` は画面の部品で、ログインを求めない。中身に Bot の情報は無い
//! - `/api/` はログインを求める (`guard`)。返事は JSON で、失敗は `{"error": 文, "key": 設定の項目}`
//! - ID は桁が落ちないように文字列で返す

mod config;
mod guilds;
mod logs;
mod status;

use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRequest, Request, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::StatusCode;
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};

use super::auth::LoginError;
use super::guard::{guard, session_token, COOKIE_NAME};
use super::listener::Peer;
use super::WebState;

/// ログインの Cookie をブラウザに残させる時間 (秒)。サーバー側の期限 (7 日) と同じ
const COOKIE_SECS: u32 = 7 * 24 * 60 * 60;

const INDEX: &str = include_str!("../assets/index.html");
/// 画面のスクリプト。`assets/js` のファイルを、この順に 1 本につなぐ。先頭に版を入れ、開いたままの画面が Bot の版の違いに気付けるようにする
const SCRIPT: &str = concat!(
	"\"use strict\";\nconst PAGE_VERSION = \"",
	env!("CARGO_PKG_VERSION"),
	"\";\n",
	include_str!("../assets/js/common.js"),
	include_str!("../assets/js/session.js"),
	include_str!("../assets/js/views.js"),
	include_str!("../assets/js/guilds.js"),
	include_str!("../assets/js/detail.js"),
	include_str!("../assets/js/config.js"),
	include_str!("../assets/js/logs.js"),
	include_str!("../assets/js/status.js"),
	include_str!("../assets/js/main.js"),
);
const STYLE: &str = include_str!("../assets/app.css");
const ICON: &str = include_str!("../../../assets/icon/watapachi-icon.svg");

/// 要求の処理の結果。
type ApiResult = Result<Json<Value>, ApiError>;

/// 失敗の返事。
#[derive(Debug)]
pub struct ApiError {
	status: StatusCode,
	message: String,
	/// 原因の設定の項目
	key: Option<String>,
	/// 受け付けるまでの秒数
	retry_after: Option<u64>,
}

impl ApiError {
	/// 失敗を作る。文には内部のパスや詳しい原因を入れないこと。
	///
	/// # 引数
	/// - `status`: HTTP の状態
	/// - `message`: 画面に出す文
	///
	/// # 例
	/// `return Err(ApiError::new(StatusCode::NOT_FOUND, "サーバーがありません"));`
	pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
		Self {
			status,
			message: message.into(),
			key: None,
			retry_after: None,
		}
	}

	/// 内部の失敗。詳しい原因はログにだけ残す。
	///
	/// # 引数
	/// - `error`: 原因
	/// - `message`: 画面に出す文
	///
	/// # 例
	/// `db.reader.read(f).await.map_err(|error| ApiError::internal(&error, "キューを読めません"))?`
	pub fn internal(error: &dyn std::fmt::Display, message: &'static str) -> Self {
		tracing::error!(%error, "管理画面: {message}");
		Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
	}
}

impl IntoResponse for ApiError {
	fn into_response(self) -> Response {
		let mut body = json!({ "error": self.message });
		if let Some(key) = self.key {
			body["key"] = Value::from(key);
		}
		let mut response = (self.status, Json(body)).into_response();
		if let Some(secs) = self.retry_after {
			response
				.headers_mut()
				.insert(header::RETRY_AFTER, HeaderValue::from(secs));
		}
		response
	}
}

/// ファイルの読み書きなどの待たせる処理を、専用のスレッドで行う。
///
/// # 引数
/// - `message`: 処理が異常終了したときに画面に出す文
/// - `work`: 待たせる処理
///
/// # エラー
/// 処理が異常終了した (panic)
///
/// # 例
/// `let dates = blocking("ログの一覧を読めません", move || list_dates(&dir)).await?;`
async fn blocking<T: Send + 'static>(
	message: &'static str,
	work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
	tokio::task::spawn_blocking(work)
		.await
		.map_err(|error| ApiError::internal(&error, message))
}

/// JSON の本文。解釈できなければ `ApiError` を返す。
struct Body<T>(T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for Body<T> {
	type Rejection = ApiError;

	async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
		Json::<T>::from_request(request, state)
			.await
			.map(|Json(value)| Self(value))
			.map_err(|rejected: JsonRejection| {
				ApiError::new(rejected.status(), "要求の形が違います")
			})
	}
}

/// 要求の振り分けを作る。
///
/// # 引数
/// - `state`: 画面の部品
///
/// # 例
/// `let router = api::router(Arc::new(state));`
pub fn router(state: Arc<WebState>) -> Router {
	Router::new()
		.route("/", get(|| asset("text/html; charset=utf-8", INDEX)))
		.route(
			"/app.js",
			get(|| asset("text/javascript; charset=utf-8", SCRIPT)),
		)
		.route("/app.css", get(|| asset("text/css; charset=utf-8", STYLE)))
		.route("/icon.svg", get(|| asset("image/svg+xml", ICON)))
		.route("/api/login", post(login))
		.route("/api/logout", post(logout))
		.route("/api/session", get(session))
		.route("/api/overview", get(guilds::overview))
		.route("/api/guilds/{guild}/queue", get(guilds::queue))
		.route("/api/guilds/{guild}/history", get(guilds::history))
		.route("/api/guilds/{guild}/channels", get(guilds::channels))
		.route(
			"/api/guilds/{guild}/settings",
			get(guilds::settings).post(guilds::change_setting),
		)
		.route("/api/guilds/{guild}/operate", post(guilds::operate))
		.route("/api/config", get(config::view))
		.route("/api/config/preview", post(config::preview))
		.route("/api/config/save", post(config::save))
		.route("/api/config/history", get(config::history))
		.route("/api/config/history/preview", post(config::preview_restore))
		.route("/api/config/history/restore", post(config::restore))
		.route(
			"/api/config/rollback/dismiss",
			post(config::dismiss_rollback),
		)
		.route("/api/logs", get(logs::lines))
		.route("/api/logs/dates", get(logs::dates))
		.route("/api/audit", get(logs::audit))
		.route("/api/status", get(status::status))
		.route("/api/restart", post(status::restart))
		.fallback(|| async { ApiError::new(StatusCode::NOT_FOUND, "ページがありません") })
		.layer(from_fn_with_state(Arc::clone(&state), guard))
		.with_state(state)
}

/// 画面の部品を返す。
async fn asset(kind: &'static str, body: &'static str) -> Response {
	([(header::CONTENT_TYPE, kind)], body).into_response()
}

/// ログインの要求。
#[derive(Deserialize)]
struct LoginBody {
	password: String,
}

/// パスワードを確かめ、ログインの印を Cookie で渡す。
async fn login(
	State(state): State<Arc<WebState>>,
	Extension(Peer(peer)): Extension<Peer>,
	Body(body): Body<LoginBody>,
) -> Result<Response, ApiError> {
	match state.auth.login(peer, body.password).await {
		Ok(login) => {
			state.audit.record(peer, "ログイン", "", true, "").await;
			let cookie = format!(
				"{COOKIE_NAME}={}; Path=/; Max-Age={COOKIE_SECS}; Secure; HttpOnly; SameSite=Strict",
				login.token
			);
			Ok((
				[(header::SET_COOKIE, cookie)],
				Json(session_body(&login.csrf)),
			)
				.into_response())
		}
		Err(error) => {
			// 締め出しの間の拒否は記録しない (連打で記録のファイルを太らせないため)
			if !matches!(error, LoginError::Locked { .. }) {
				let mut detail = error.to_string();
				if state.auth.is_locked(peer) {
					detail.push_str("。失敗が続いたため、しばらく締め出します");
				}
				state
					.audit
					.record(peer, "ログイン", "", false, &detail)
					.await;
			}
			let status = match error {
				LoginError::WrongPassword => StatusCode::UNAUTHORIZED,
				LoginError::Locked { .. } => StatusCode::TOO_MANY_REQUESTS,
				LoginError::Unavailable => StatusCode::INTERNAL_SERVER_ERROR,
			};
			let mut refused = ApiError::new(status, error.to_string());
			if let LoginError::Locked { retry_after } = error {
				refused.retry_after = Some(retry_after.as_secs().max(1));
			}
			Err(refused)
		}
	}
}

/// ログインの返事の中身。
fn session_body(csrf: &str) -> Value {
	json!({ "csrf": csrf, "version": env!("CARGO_PKG_VERSION") })
}

/// ログインしているかを確かめ、合言葉を返す (画面を読み込み直したとき)。
async fn session(State(state): State<Arc<WebState>>, headers: HeaderMap) -> ApiResult {
	let csrf = session_token(&headers)
		.and_then(|token| state.auth.session(token))
		.ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "ログインしてください"))?;
	Ok(Json(session_body(&csrf)))
}

/// ログインの印を捨てる。
async fn logout(
	State(state): State<Arc<WebState>>,
	Extension(Peer(peer)): Extension<Peer>,
	headers: HeaderMap,
) -> Response {
	if let Some(token) = session_token(&headers) {
		state.auth.logout(token);
	}
	state.audit.record(peer, "ログアウト", "", true, "").await;
	let cookie = format!("{COOKIE_NAME}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Strict");
	([(header::SET_COOKIE, cookie)], Json(json!({}))).into_response()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn assets_have_no_inline_or_external_parts() {
		for (name, text) in [("html", INDEX), ("js", SCRIPT), ("css", STYLE)] {
			for word in ["http://", "https://", "@import", "url("] {
				assert!(!text.contains(word), "{name} に {word}");
			}
		}
		for word in [
			"<style",
			"style=",
			"onclick=",
			"onload=",
			"onerror=",
			"javascript:",
		] {
			assert!(!INDEX.contains(word), "{word}");
		}
		// スクリプトは外の 1 つだけで、中身を直に書かない
		assert_eq!(INDEX.matches("<script").count(), 1);
		assert!(INDEX.contains("<script src=\"/app.js\" defer></script>"));
	}

	#[test]
	fn script_never_builds_html_from_text() {
		for word in [
			"innerHTML",
			"outerHTML",
			"insertAdjacentHTML",
			"document.write",
			"eval(",
			"new Function",
			"DOMParser",
			"createContextualFragment",
		] {
			assert!(!SCRIPT.contains(word), "{word}");
		}
	}
}

//! 管理画面の要求の確認と、返事のヘッダー。
//! - すべての要求: `Host` が登録した宛先であること
//! - 変更を伴う要求: `Origin` が登録した宛先であること
//! - `/api/` の要求 (ログインを除く): ログインしていること。変更を伴うものは合言葉のヘッダーも合うこと
//! - ログインの期限は、変更を伴う要求でだけ延ばす (画面の自動の更新では延ばさない)
//! - すべての返事に、外の部品を読ませない・枠に入れさせない・残させないためのヘッダーを付ける

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};

use super::api::ApiError;
use super::WebState;
use crate::config::WebAddress;

/// ログインの印の Cookie の名前。`__Host-` は、HTTPS で、このホストの全体にだけ効くことをブラウザに確かめさせる
pub const COOKIE_NAME: &str = "__Host-watapachi";
/// 変更を伴う要求に求める合言葉のヘッダー。
pub const CSRF_HEADER: &str = "x-csrf-token";
/// HTTPS の既定のポート。`Host` と `Origin` で省かれる
const HTTPS_PORT: u16 = 443;
/// ログインを求めない API。
const LOGIN_PATH: &str = "/api/login";
/// ログインを求める経路の前置き。
const API_PREFIX: &str = "/api/";
/// すべての返事に付けるヘッダー。
const RESPONSE_HEADERS: [(HeaderName, &str); 6] = [
	(
		header::CONTENT_SECURITY_POLICY,
		"default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; form-action 'none'; base-uri 'none'; frame-ancestors 'none'",
	),
	(header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
	(header::X_FRAME_OPTIONS, "DENY"),
	(header::REFERRER_POLICY, "no-referrer"),
	(header::CACHE_CONTROL, "no-store"),
	(
		HeaderName::from_static("cross-origin-opener-policy"),
		"same-origin",
	),
];

/// 受け付ける宛先。
#[derive(Debug, Clone)]
pub struct Hosts(Vec<String>);

impl Hosts {
	/// 待ち受けのアドレスとホスト名から作る。
	///
	/// # 引数
	/// - `address`: `[web]` の設定
	///
	/// # 例
	/// `let hosts = Hosts::new(&address);`
	pub fn new(address: &WebAddress) -> Self {
		let port = address.listen.port();
		let names = [
			Some(address.listen.ip().to_string()),
			address.hostname.clone(),
		];
		let mut hosts = Vec::new();
		for name in names.into_iter().flatten() {
			if port == HTTPS_PORT {
				hosts.push(name.clone());
			}
			hosts.push(format!("{name}:{port}"));
		}
		Self(hosts)
	}

	/// `Host` のヘッダーが合うか。
	fn accepts_host(&self, headers: &HeaderMap) -> bool {
		single(headers, &header::HOST)
			.is_some_and(|host| self.0.iter().any(|own| own.eq_ignore_ascii_case(host)))
	}

	/// `Origin` のヘッダーが合うか。
	fn accepts_origin(&self, headers: &HeaderMap) -> bool {
		single(headers, &header::ORIGIN)
			.and_then(|origin| origin.strip_prefix("https://"))
			.is_some_and(|host| self.0.iter().any(|own| own.eq_ignore_ascii_case(host)))
	}
}

/// 1 つだけあるヘッダーの値。無い、重なっている、文字でないなら None。
fn single<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<&'a str> {
	let mut values = headers.get_all(name).iter();
	let value = values.next()?;
	values.next().is_none().then(|| value.to_str().ok())?
}

/// ログインの印を Cookie から取り出す。
///
/// # 引数
/// - `headers`: 要求のヘッダー
///
/// # 例
/// `if let Some(token) = session_token(&headers) { auth.logout(token); }`
pub fn session_token(headers: &HeaderMap) -> Option<&str> {
	headers
		.get_all(header::COOKIE)
		.iter()
		.filter_map(|value| value.to_str().ok())
		.flat_map(|value| value.split(';'))
		.filter_map(|pair| pair.trim().split_once('='))
		.find(|(name, _)| *name == COOKIE_NAME)
		.map(|(_, value)| value)
}

/// 要求を確かめて次へ渡し、返事にヘッダーを付ける。
///
/// # 引数
/// - `state`: 画面の部品
/// - `request`: 要求
/// - `next`: 次の処理
///
/// # 例
/// `router.layer(middleware::from_fn_with_state(state, guard))`
pub async fn guard(State(state): State<Arc<WebState>>, request: Request, next: Next) -> Response {
	let mut response = match check(&state, &request) {
		Ok(()) => next.run(request).await,
		Err(refused) => refused.into_response(),
	};
	let headers = response.headers_mut();
	for (name, value) in RESPONSE_HEADERS {
		headers.insert(name, HeaderValue::from_static(value));
	}
	response
}

/// 要求を受け付けてよいか。
fn check(state: &WebState, request: &Request) -> Result<(), ApiError> {
	let headers = request.headers();
	if !state.hosts.accepts_host(headers) {
		return Err(ApiError::new(
			StatusCode::MISDIRECTED_REQUEST,
			"宛先が違います",
		));
	}
	let changes = !matches!(*request.method(), Method::GET | Method::HEAD);
	if changes && !state.hosts.accepts_origin(headers) {
		return Err(ApiError::new(
			StatusCode::FORBIDDEN,
			"この画面からの要求ではありません",
		));
	}
	let path = request.uri().path();
	if !path.starts_with(API_PREFIX) || path == LOGIN_PATH {
		return Ok(());
	}
	let (token, csrf) = session_token(headers)
		.and_then(|token| Some((token, state.auth.session(token)?)))
		.ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "ログインしてください"))?;
	if !changes {
		return Ok(());
	}
	let sent = headers
		.get(CSRF_HEADER)
		.and_then(|value| value.to_str().ok());
	if sent != Some(csrf.as_str()) {
		return Err(ApiError::new(
			StatusCode::FORBIDDEN,
			"画面を読み込み直してください",
		));
	}
	state.auth.touch(token);
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	fn hosts(listen: &str, hostname: Option<&str>) -> Hosts {
		Hosts::new(&WebAddress {
			listen: listen.parse().unwrap(),
			allow: Vec::new(),
			hostname: hostname.map(str::to_owned),
		})
	}

	fn headers(pairs: &[(HeaderName, &str)]) -> HeaderMap {
		let mut map = HeaderMap::new();
		for (name, value) in pairs {
			map.append(name.clone(), HeaderValue::from_str(value).unwrap());
		}
		map
	}

	#[test]
	fn only_own_host_and_origin_are_accepted() {
		let own = hosts("192.168.0.10:8443", Some("bot"));
		for (host, ok) in [
			("192.168.0.10:8443", true),
			("BOT:8443", true),
			("192.168.0.10", false),
			("evil.example:8443", false),
			("192.168.0.10:8443.evil.example", false),
			("", false),
		] {
			assert_eq!(
				own.accepts_host(&headers(&[(header::HOST, host)])),
				ok,
				"{host}"
			);
			let origin = format!("https://{host}");
			let map = headers(&[(header::ORIGIN, origin.as_str())]);
			assert_eq!(own.accepts_origin(&map), ok, "{origin}");
		}
		for origin in ["http://192.168.0.10:8443", "null"] {
			assert!(!own.accepts_origin(&headers(&[(header::ORIGIN, origin)])));
		}
		assert!(!own.accepts_origin(&HeaderMap::new()));
		let doubled = headers(&[
			(header::HOST, "192.168.0.10:8443"),
			(header::HOST, "evil.example"),
		]);
		assert!(!own.accepts_host(&doubled));
		assert!(hosts("192.168.0.10:443", None)
			.accepts_host(&headers(&[(header::HOST, "192.168.0.10")])));
	}

	#[test]
	fn session_cookie_is_found_among_others() {
		let map = headers(&[(header::COOKIE, "a=1; __Host-watapachi=token; b=2")]);
		assert_eq!(session_token(&map), Some("token"));
		assert_eq!(
			session_token(&headers(&[(header::COOKIE, "watapachi=x")])),
			None
		);
	}
}

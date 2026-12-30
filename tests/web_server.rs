//! 管理画面の、実際に TLS で待ち受けた試験。
//! - 本機の中 (127.0.0.1) の空いたポートで待ち受け、作った認証局だけを信頼するクライアントでつなぐ
//! - Discord の代わりに、キャッシュへ 1 つのサーバーを入れて使う

#[path = "support/actor_env.rs"]
mod actor_env;
#[path = "support/fake_audio.rs"]
mod fake_audio;
#[path = "support/fake_notifier.rs"]
mod fake_notifier;
#[path = "support/fake_resolver.rs"]
mod fake_resolver;

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::Router;
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;
use twilight_cache_inmemory::DefaultInMemoryCache;
use twilight_model::gateway::payload::incoming::GuildCreate;
use twilight_model::guild::Guild;

use actor_env::*;
use fake_audio::AudioOp;
use watapachi_bot::app::config_guard::ConfigGuard;
use watapachi_bot::audio::backend::AudioError;
use watapachi_bot::config::{Config, WebAddress};
use watapachi_bot::domain::UserId;
use watapachi_bot::guild::message::{GuildMessage, Operation};
use watapachi_bot::guild::registry::GuildRegistry;
use watapachi_bot::guild::state::PlayerState;
use watapachi_bot::lang::{GuildLangs, Lang};
use watapachi_bot::resolver::pool::WorkerState;
use watapachi_bot::web::auth::hash_password;
use watapachi_bot::web::net::Ipv4Range;
use watapachi_bot::web::probe::BotProbe;
use watapachi_bot::web::snapshots::{Reading, Snapshots};
use watapachi_bot::web::{api, cert, listener, WebParts, WebState};

const PASSWORD: &str = "correct horse battery";
const BOT: u64 = 9;
/// 誰も居ないボイスチャンネル。
const EMPTY_VOICE: u64 = 21;
/// JavaScript の数値では桁が落ちる大きさのサーバーの ID。
const BIG_GUILD: u64 = 1_322_614_499_982_708_831;
/// 題名やサーバー名に紛れ込む HTML。
const HTML: &str = "<img src=x onerror=alert(1)>";

/// 様子の偽の読み取り口。
struct FakeProbe;

#[async_trait]
impl BotProbe for FakeProbe {
	fn connected(&self) -> bool {
		true
	}

	fn accepting(&self) -> bool {
		true
	}

	async fn workers(&self) -> Vec<WorkerState> {
		vec![WorkerState::Idle, WorkerState::Failed]
	}

	fn paused_for(&self) -> Option<Duration> {
		None
	}

	fn yt_dlp_version(&self) -> Option<String> {
		Some("2026.12.6".to_owned())
	}
}

/// サーバーを 1 つ作る。ボイスチャンネル `VOICE` に `USER` が居る。
fn guild_json(id: u64, name: &str) -> Guild {
	let channel = |channel: u64, kind: u8, name: &str| {
		json!({"id": channel.to_string(), "type": kind, "name": name, "position": channel,
			"guild_id": id.to_string(), "permission_overwrites": []})
	};
	let channels = if id == GUILD {
		json!([
			channel(TEXT, 0, "chat"),
			channel(VOICE, 2, "voice"),
			channel(EMPTY_VOICE, 2, "empty")
		])
	} else {
		json!([])
	};
	let states = if id == GUILD {
		json!([{"user_id": USER.to_string(), "channel_id": VOICE.to_string(), "session_id": "s",
			"guild_id": id.to_string(),
			"deaf": false, "mute": false, "self_deaf": false, "self_mute": false, "self_video": false,
			"suppress": false, "request_to_speak_timestamp": null}])
	} else {
		json!([])
	};
	serde_json::from_value(json!({
		"id": id.to_string(), "name": name, "owner_id": "3",
		"premium_progress_bar_enabled": false,
		"afk_timeout": 300, "default_message_notifications": 0, "explicit_content_filter": 0,
		"features": [], "mfa_level": 0, "nsfw_level": 0, "preferred_locale": "ja",
		"premium_tier": 0, "system_channel_flags": 0, "verification_level": 0,
		"roles": [], "channels": channels, "members": [],
		"voice_states": states, "emojis": [], "stickers": [], "threads": [], "presences": [],
		"stage_instances": [], "guild_scheduled_events": []
	}))
	.unwrap()
}

/// 待ち受けている画面。
struct Site {
	env: Arc<Env>,
	base: String,
	port: u16,
	client: Client,
	restart: watch::Receiver<bool>,
	stop: watch::Sender<bool>,
	task: JoinHandle<()>,
	dir: TempDir,
	/// 待ち受けを通さずに要求を渡す口 (時間を止めた試験で使う)
	router: Router,
}

/// ログイン済みの利用者。
struct User {
	cookie: String,
	csrf: String,
}

impl Site {
	/// 画面を開く。`allow` は接続を許す範囲、`supervised` は起動し直す者が居るか。
	async fn open_with(allow: &str, supervised: bool) -> Self {
		let _ = rustls::crypto::ring::default_provider().install_default();
		let dir = tempfile::tempdir().unwrap();
		let env = Env::with_config(|config| {
			config.paths.logs = dir.path().join("logs");
		});
		let config_path = dir.path().join("config.toml");
		std::fs::write(&config_path, include_str!("../config.example.toml")).unwrap();
		let state = dir.path().join("data");

		let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
		let port = tcp.local_addr().unwrap().port();
		let address = WebAddress {
			listen: format!("127.0.0.1:{port}").parse().unwrap(),
			allow: vec![Ipv4Range::parse(allow).unwrap()],
			hostname: None,
		};
		let now = OffsetDateTime::now_utc();
		let issued = cert::issue(Ipv4Addr::LOCALHOST, None, now).unwrap();
		let certs = dir.path().join("certs");
		issued.write(&certs).unwrap();
		let (tls, info) = cert::load(&certs, &address, now).unwrap();

		let cache = Arc::new(DefaultInMemoryCache::new());
		for (id, name) in [(GUILD, HTML), (BIG_GUILD, "big")] {
			cache.update(&GuildCreate::Available(guild_json(id, name)));
		}
		let (restart_sender, restart) = watch::channel(false);
		let env = Arc::new(env);
		let parts = WebParts {
			config: env.config.clone(),
			guard: ConfigGuard::new(&config_path, &state),
			state,
			db: env.db.handles.clone(),
			registry: Arc::new(GuildRegistry::new(env.deps())),
			langs: Arc::new(GuildLangs::new(Lang::Ja, Vec::new())),
			cache,
			bot_id: UserId::new(BOT),
			probe: Arc::new(FakeProbe),
			restart: supervised.then_some(restart_sender),
		};
		let state = WebState::new(parts, &address, hash_password(PASSWORD).unwrap(), info).unwrap();
		let router = api::router(Arc::new(state));
		let (stop, stop_receiver) = watch::channel(false);
		let task = tokio::spawn(listener::serve(
			tcp,
			tls,
			address.allow,
			router.clone(),
			stop_receiver,
		));
		let ca = reqwest::Certificate::from_pem(issued.ca_pem.as_bytes()).unwrap();
		Self {
			env,
			base: format!("https://127.0.0.1:{port}"),
			port,
			client: Client::builder()
				.tls_certs_only([ca])
				.no_proxy()
				.build()
				.unwrap(),
			restart,
			stop,
			task,
			dir,
			router,
		}
	}

	async fn open() -> Self {
		Self::open_with("127.0.0.0/8", true).await
	}

	async fn login(&self) -> User {
		let response = self
			.client
			.post(format!("{}/api/login", self.base))
			.header("origin", &self.base)
			.json(&json!({ "password": PASSWORD }))
			.send()
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let cookie = response.headers()["set-cookie"]
			.to_str()
			.unwrap()
			.to_owned();
		for word in ["__Host-", "Secure", "HttpOnly", "SameSite=Strict", "Path=/"] {
			assert!(cookie.contains(word), "{word}");
		}
		let body: Value = response.json().await.unwrap();
		User {
			cookie: cookie.split(';').next().unwrap().to_owned(),
			csrf: body["csrf"].as_str().unwrap().to_owned(),
		}
	}

	/// ログイン済みの要求を送る。`body` があれば POST。
	async fn call(&self, user: &User, path: &str, body: Option<Value>) -> Response {
		let method = if body.is_some() {
			Method::POST
		} else {
			Method::GET
		};
		let mut request = self
			.client
			.request(method, format!("{}{path}", self.base))
			.header("cookie", &user.cookie)
			.header("origin", &self.base)
			.header("x-csrf-token", &user.csrf);
		if let Some(body) = body {
			request = request.json(&body);
		}
		request.send().await.unwrap()
	}

	/// 成功するはずの要求の中身。
	async fn ok(&self, user: &User, path: &str, body: Option<Value>) -> Value {
		let response = self.call(user, path, body).await;
		let status = response.status();
		let body: Value = response.json().await.unwrap();
		assert!(status.is_success(), "{path}: {status} {body}");
		body
	}

	fn guild_path(rest: &str) -> String {
		format!("/api/guilds/{GUILD}/{rest}")
	}
}

/// 経路の一覧 (要求の方法と経路)。`api::router` に足したら、ここにも足す。
const PROTECTED: [(&str, &str); 22] = [
	("POST", "/api/logout"),
	("GET", "/api/session"),
	("GET", "/api/overview"),
	("GET", "/api/guilds/1/queue"),
	("GET", "/api/guilds/1/history"),
	("GET", "/api/guilds/1/channels"),
	("GET", "/api/guilds/1/settings"),
	("POST", "/api/guilds/1/settings"),
	("POST", "/api/guilds/1/operate"),
	("GET", "/api/config"),
	("POST", "/api/config/preview"),
	("POST", "/api/config/save"),
	("GET", "/api/config/history"),
	("POST", "/api/config/history/preview"),
	("POST", "/api/config/history/restore"),
	("POST", "/api/config/rollback/dismiss"),
	("GET", "/api/logs?date=2026-12-30"),
	("GET", "/api/logs/dates"),
	("GET", "/api/audit"),
	("GET", "/api/status"),
	("POST", "/api/restart"),
	("GET", "/api/unknown"),
];

#[test]
fn route_list_is_complete() {
	let source = include_str!("../src/web/api/mod.rs");
	for path in source.split('"').filter(|text| text.starts_with("/api/")) {
		let path = path.replace("{guild}", "1");
		let listed = PROTECTED
			.iter()
			.any(|(_, own)| own.split('?').next() == Some(path.as_str()));
		assert!(listed || path == "/api/login" || path == "/api/", "{path}");
	}
}

#[tokio::test]
async fn every_api_requires_login_origin_and_csrf() {
	let site = Site::open().await;
	let user = site.login().await;
	for (method, path) in PROTECTED {
		let send = |cookie: Option<&str>, origin: Option<&str>, csrf: Option<&str>| {
			let mut request = site
				.client
				.request(method.parse().unwrap(), format!("{}{path}", site.base))
				.json(&json!({}));
			for (name, value) in [
				("cookie", cookie),
				("origin", origin),
				("x-csrf-token", csrf),
			] {
				if let Some(value) = value {
					request = request.header(name, value);
				}
			}
			async move { request.send().await.unwrap().status() }
		};
		let own = Some(site.base.as_str());
		assert_eq!(
			send(None, own, None).await,
			StatusCode::UNAUTHORIZED,
			"{path}"
		);
		let forged = Some("__Host-watapachi=0000");
		assert_eq!(
			send(forged, own, None).await,
			StatusCode::UNAUTHORIZED,
			"{path}"
		);
		if method == "POST" {
			let cookie = Some(user.cookie.as_str());
			let csrf = Some(user.csrf.as_str());
			assert_eq!(
				send(cookie, own, None).await,
				StatusCode::FORBIDDEN,
				"{path}"
			);
			assert_eq!(
				send(cookie, own, Some("x")).await,
				StatusCode::FORBIDDEN,
				"{path}"
			);
			assert_eq!(
				send(cookie, None, csrf).await,
				StatusCode::FORBIDDEN,
				"{path}"
			);
			let foreign = Some("https://evil.example");
			assert_eq!(
				send(cookie, foreign, csrf).await,
				StatusCode::FORBIDDEN,
				"{path}"
			);
		}
	}
	assert!(!*site.restart.borrow(), "断った要求で再起動していないこと");
}

#[tokio::test]
async fn login_needs_the_password_and_own_origin() {
	let site = Site::open().await;
	let send = |origin: String, password: &str| {
		site.client
			.post(format!("{}/api/login", site.base))
			.header("origin", origin)
			.json(&json!({ "password": password }))
			.send()
	};
	let own = || site.base.clone();
	assert_eq!(
		send("https://evil.example".to_owned(), PASSWORD)
			.await
			.unwrap()
			.status(),
		StatusCode::FORBIDDEN
	);
	for _ in 0..5 {
		assert_eq!(
			send(own(), "wrong").await.unwrap().status(),
			StatusCode::UNAUTHORIZED
		);
	}
	let locked = send(own(), PASSWORD).await.unwrap();
	assert_eq!(locked.status(), StatusCode::TOO_MANY_REQUESTS);
	assert!(locked.headers().contains_key("retry-after"));
}

/// 返事を待たずに切っても、失敗が数えられて締め出されること。締め出しの間の連打は記録に残さないこと。
#[tokio::test]
async fn disconnecting_early_does_not_escape_the_lockout() {
	let site = Site::open().await;
	let user = site.login().await;
	let send = |password: &'static str| {
		site.client
			.post(format!("{}/api/login", site.base))
			.header("origin", &site.base)
			.json(&json!({ "password": password }))
	};
	for _ in 0..8 {
		// 照合 (Argon2) が終わる前に切る
		let cut = tokio::time::timeout(Duration::from_millis(25), send("wrong").send()).await;
		drop(cut);
	}
	let mut status = StatusCode::OK;
	for _ in 0..200 {
		status = send(PASSWORD).send().await.unwrap().status();
		if status == StatusCode::TOO_MANY_REQUESTS {
			break;
		}
		assert_eq!(status, StatusCode::OK);
		// 正しいパスワードで数え直しになるため、切る要求を送り直す
		for _ in 0..6 {
			let _ = tokio::time::timeout(Duration::from_millis(25), send("wrong").send()).await;
		}
		tokio::time::sleep(Duration::from_millis(500)).await;
	}
	assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
	let count = |body: &Value| body["total"].as_u64().unwrap();
	let before = count(&site.ok(&user, "/api/audit", None).await);
	for _ in 0..20 {
		send("wrong").send().await.unwrap();
	}
	assert_eq!(count(&site.ok(&user, "/api/audit", None).await), before);
}

#[tokio::test]
async fn outside_peer_gets_zero_bytes() {
	// 本機の中からの接続を、範囲の外として扱わせる
	let site = Site::open_with("192.168.0.0/24", true).await;
	let mut stream = TcpStream::connect(("127.0.0.1", site.port)).await.unwrap();
	let _ = stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").await;
	let mut received = Vec::new();
	// 切られ方 (終わりか中断か) は問わず、1 バイトも届かないこと
	let _ = stream.read_to_end(&mut received).await;
	assert!(received.is_empty());
	assert!(site.client.get(&site.base).send().await.is_err());
}

#[tokio::test]
async fn plain_http_gets_no_page() {
	let site = Site::open().await;
	let mut stream = TcpStream::connect(("127.0.0.1", site.port)).await.unwrap();
	let request = format!("GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n", site.port);
	stream.write_all(request.as_bytes()).await.unwrap();
	let mut received = Vec::new();
	let _ = stream.read_to_end(&mut received).await;
	let text = String::from_utf8_lossy(&received);
	assert!(!text.contains("HTTP/") && !text.contains("html"), "{text}");
}

#[tokio::test]
async fn old_tls_and_unknown_ca_are_refused() {
	let site = Site::open().await;
	// 認証局を信頼していない利用者には、ブラウザと同じくつながらない
	let stranger = Client::builder().no_proxy().build();
	if let Ok(stranger) = stranger {
		assert!(stranger.get(&site.base).send().await.is_err());
	}
	// TLS 1.2 の ClientHello (supported_versions の拡張なし) には、警告だけを返して切る
	let mut hello = vec![
		0x16, 0x03, 0x01, 0x00, 0x2f, 0x01, 0x00, 0x00, 0x2b, 0x03, 0x03,
	];
	hello.extend([7u8; 32]);
	hello.extend([0x00, 0x00, 0x04, 0xc0, 0x2b, 0xc0, 0x2f, 0x01, 0x00]);
	let mut stream = TcpStream::connect(("127.0.0.1", site.port)).await.unwrap();
	stream.write_all(&hello).await.unwrap();
	let mut received = Vec::new();
	let _ = stream.read_to_end(&mut received).await;
	assert_eq!(received.first(), Some(&0x15), "TLS の警告");
}

#[tokio::test]
async fn pages_have_security_headers_and_wrong_host_is_refused() {
	let site = Site::open().await;
	for path in ["/", "/app.js", "/app.css", "/api/overview", "/nothing"] {
		let response = site
			.client
			.get(format!("{}{path}", site.base))
			.send()
			.await
			.unwrap();
		let headers = response.headers();
		let policy = headers["content-security-policy"].to_str().unwrap();
		assert!(policy.contains("default-src 'none'") && policy.contains("frame-ancestors 'none'"));
		assert!(!policy.contains("unsafe"));
		assert_eq!(headers["x-content-type-options"], "nosniff");
		assert_eq!(headers["cache-control"], "no-store");
		assert_eq!(headers["referrer-policy"], "no-referrer");
	}
	let refused = site
		.client
		.get(&site.base)
		.header("host", "evil.example")
		.send()
		.await
		.unwrap();
	assert_eq!(refused.status(), StatusCode::MISDIRECTED_REQUEST);
}

#[tokio::test]
async fn overview_uses_string_ids_and_plain_names() {
	let site = Site::open().await;
	let user = site.login().await;
	let body = site.ok(&user, "/api/overview", None).await;
	let guilds = body["guilds"].as_array().unwrap();
	assert_eq!(guilds.len(), 2);
	let big = guilds.iter().find(|guild| guild["name"] == "big").unwrap();
	assert_eq!(big["id"], BIG_GUILD.to_string());
	let own = guilds.iter().find(|guild| guild["name"] == HTML).unwrap();
	assert_eq!(own["name"], HTML);
	assert_eq!((&own["state"], &own["queue"]), (&json!("idle"), &json!(0)));
	assert_eq!(own["volume_percent"], 25);
	let missing = site.call(&user, "/api/guilds/99/queue", None).await;
	assert_eq!(missing.status(), StatusCode::NOT_FOUND);
	let bad = site.call(&user, "/api/guilds/abc/queue", None).await;
	assert_eq!(bad.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn joining_plays_the_queue_and_empty_channels_are_refused() {
	let site = Site::open().await;
	let user = site.login().await;
	let a = vid('a');
	site.env.set_videos(&[&a]);
	let item = watapachi_bot::db::queue::NewQueueItem {
		key: a.clone(),
		title: HTML.to_owned(),
		duration_s: Some(10),
		requester_id: UserId::new(USER),
	};
	site.env
		.write(move |c| watapachi_bot::db::queue::append(c, guild(), &[item], 100).map(drop))
		.await;
	let queue = site.ok(&user, &Site::guild_path("queue"), None).await;
	assert_eq!(
		(&queue["total"], &queue["items"][0]["title"]),
		(&json!(1), &json!(HTML))
	);

	let operate = Site::guild_path("operate");
	let join =
		|voice: u64| json!({"op": "join", "voice": voice.to_string(), "text": TEXT.to_string()});
	for voice in [EMPTY_VOICE, TEXT, 999] {
		let refused = site.call(&user, &operate, Some(join(voice))).await;
		assert_eq!(
			refused.status(),
			StatusCode::UNPROCESSABLE_ENTITY,
			"{voice}"
		);
	}
	let accepted = site.ok(&user, &operate, Some(join(VOICE))).await;
	assert_eq!(accepted["outcome"], "accepted");
	wait_until("再生の開始", || started(&site.env.audio, &a)).await;
	let body = site.ok(&user, "/api/overview", None).await;
	let own = body["guilds"]
		.as_array()
		.unwrap()
		.iter()
		.find(|found| found["name"] == HTML)
		.unwrap()
		.clone();
	assert_eq!(own["voice"]["name"], "voice");
	assert_eq!(own["voice"]["listeners"], 1);
	assert_eq!(own["track"]["title"], HTML);
	assert_eq!(own["last_result"]["ok"], true);

	let paused = site.ok(&user, &operate, Some(json!({"op": "pause"}))).await;
	assert_eq!(paused["outcome"], "done");
	let audit = site.ok(&user, "/api/audit", None).await;
	let actions: Vec<&str> = audit["items"]
		.as_array()
		.unwrap()
		.iter()
		.filter_map(|entry| entry["action"].as_str())
		.collect();
	assert_eq!(actions[0], "一時停止");
	assert!(actions.contains(&"ログイン"));
	assert_eq!(audit["items"][0]["target"], HTML);

	// サーバーの名前と操作の名前で絞り込める (全角の空白でも区切れる)
	let mut url = reqwest::Url::parse("http://x/api/audit").unwrap();
	url.query_pairs_mut()
		.append_pair("q", &format!("{HTML}\u{3000}一時停止"));
	let path = format!("{}?{}", url.path(), url.query().unwrap());
	let found = site.ok(&user, &path, None).await;
	assert_eq!(found["total"], 1);
	assert_eq!(found["items"][0]["action"], "一時停止");
	let past_the_end = site.ok(&user, &format!("{path}&offset=50"), None).await;
	assert_eq!(past_the_end["total"], 1);
	assert_eq!(past_the_end["items"], json!([]));
}

#[tokio::test]
async fn failed_join_reports_the_reason_on_the_next_overview() {
	let site = Site::open().await;
	let user = site.login().await;
	let a = vid('a');
	let item = watapachi_bot::db::queue::NewQueueItem {
		key: a.clone(),
		title: title(&a),
		duration_s: None,
		requester_id: UserId::new(USER),
	};
	site.env
		.write(move |c| watapachi_bot::db::queue::append(c, guild(), &[item], 100).map(drop))
		.await;
	site.env
		.audio
		.fail_next(AudioOp::Connect, AudioError::Timeout);
	let body = json!({"op": "join", "voice": VOICE.to_string(), "text": TEXT.to_string()});
	site.ok(&user, &Site::guild_path("operate"), Some(body))
		.await;
	let mut last = Value::Null;
	for _ in 0..100 {
		let body = site.ok(&user, "/api/overview", None).await;
		last = body["guilds"]
			.as_array()
			.unwrap()
			.iter()
			.find(|found| found["name"] == HTML)
			.unwrap()["last_result"]
			.clone();
		if !last.is_null() {
			break;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	assert_eq!(last["ok"], false);
	assert_eq!(last["message"], "通話に接続できませんでした");
	assert_eq!(site.env.queue_ids(), vec![a]);
}

#[tokio::test]
async fn guild_settings_are_saved_and_checked() {
	let site = Site::open().await;
	let user = site.login().await;
	let path = Site::guild_path("settings");
	for (item, value) in [
		("queue_limit", json!(30)),
		("alone_timeout_secs", json!(0)),
		("lang", json!("en")),
		("admin_add", json!(USER.to_string())),
	] {
		site.ok(&user, &path, Some(json!({"item": item, "value": value})))
			.await;
	}
	let own = site.ok(&user, &path, None).await;
	assert_eq!(
		(&own["queue_limit"], &own["alone_timeout_secs"]),
		(&json!(30), &json!(0))
	);
	assert_eq!(own["lang"], "en");
	assert_eq!(own["admins"][0]["id"], USER.to_string());
	for (item, value) in [
		("queue_limit", json!(0)),
		("queue_limit", json!(10001)),
		("lang", json!("fr")),
	] {
		let refused = site
			.call(&user, &path, Some(json!({"item": item, "value": value})))
			.await;
		assert_eq!(
			refused.status(),
			StatusCode::UNPROCESSABLE_ENTITY,
			"{item} {value}"
		);
	}
}

#[tokio::test]
async fn config_is_edited_with_the_hash() {
	let site = Site::open().await;
	let user = site.login().await;
	let view = site.ok(&user, "/api/config", None).await;
	let hash = view["hash"].as_str().unwrap().to_owned();
	let body = |hash: &str, key: &str, value: Value| json!({"hash": hash, "changes": {key: value}});
	let preview = site
		.ok(
			&user,
			"/api/config/preview",
			Some(body(&hash, "bot.prefix", json!("!"))),
		)
		.await;
	assert_eq!(preview["changes"][0]["before"], "?");
	let config = site.dir.path().join("config.toml");
	assert_eq!(Config::load(&config).unwrap().bot.prefix, "?");

	for (key, value, status) in [
		(
			"worker.worker_count",
			json!(0),
			StatusCode::UNPROCESSABLE_ENTITY,
		),
		("paths.uv", json!("evil.exe"), StatusCode::FORBIDDEN),
		("web.allow", json!(["10.0.0.0/8"]), StatusCode::FORBIDDEN),
	] {
		let refused = site
			.call(&user, "/api/config/save", Some(body(&hash, key, value)))
			.await;
		assert_eq!(refused.status(), status, "{key}");
		let refused: Value = refused.json().await.unwrap();
		assert_eq!(refused["key"], key);
	}
	site.ok(
		&user,
		"/api/config/save",
		Some(body(&hash, "bot.prefix", json!("!"))),
	)
	.await;
	assert_eq!(Config::load(&config).unwrap().bot.prefix, "!");
	assert_eq!(
		site.ok(&user, "/api/overview", None).await["unapplied"],
		true
	);
	// 古い画面からの保存
	let stale = site
		.call(
			&user,
			"/api/config/save",
			Some(body(&hash, "bot.prefix", json!("$"))),
		)
		.await;
	assert_eq!(stale.status(), StatusCode::CONFLICT);

	let history = site.ok(&user, "/api/config/history", None).await;
	let name = history["items"][0]["name"].as_str().unwrap().to_owned();
	let now = site.ok(&user, "/api/config", None).await;
	site.ok(
		&user,
		"/api/config/history/restore",
		Some(json!({"hash": now["hash"], "name": name})),
	)
	.await;
	assert_eq!(Config::load(&config).unwrap().bot.prefix, "?");
}

#[tokio::test]
async fn logs_are_read_by_date_only() {
	let site = Site::open().await;
	let user = site.login().await;
	let logs = site.dir.path().join("logs");
	std::fs::write(logs.join("watapachi-bot.2026-12-30.log"), "one\ntwo\n").unwrap();
	let dates = site.ok(&user, "/api/logs/dates", None).await;
	assert_eq!(dates["dates"], json!(["2026-12-30"]));
	let found = site
		.ok(&user, "/api/logs?date=2026-12-30&lines=1", None)
		.await;
	assert_eq!(found["lines"], json!(["two"]));
	for date in ["..%2F..%2Fconfig", "2026-12-30%2F..%2Fx", ""] {
		let refused = site
			.call(&user, &format!("/api/logs?date={date}"), None)
			.await;
		assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "{date}");
	}
	let none = site.call(&user, "/api/logs?date=2020-01-01", None).await;
	assert_eq!(none.status(), StatusCode::NOT_FOUND);
}

/// HTTP の決まりに縛られずに送れる、画面への TLS の接続。
async fn raw_tls(site: &Site) -> tokio_rustls::client::TlsStream<TcpStream> {
	let ca = std::fs::read(site.dir.path().join("certs").join("ca.crt")).unwrap();
	let mut roots = rustls::RootCertStore::empty();
	roots
		.add(rustls::pki_types::pem::PemObject::from_pem_slice(&ca).unwrap())
		.unwrap();
	let tls = rustls::ClientConfig::builder()
		.with_root_certificates(roots)
		.with_no_client_auth();
	let connector = tokio_rustls::TlsConnector::from(Arc::new(tls));
	let tcp = TcpStream::connect(("127.0.0.1", site.port)).await.unwrap();
	let name = rustls::pki_types::ServerName::from(std::net::IpAddr::from([127, 0, 0, 1]));
	connector.connect(name, tcp).await.unwrap()
}

/// 本文を送り切らない要求は時間で断り、接続の枠を返すこと。
#[tokio::test]
async fn slow_bodies_do_not_hold_connections() {
	let site = Site::open().await;
	let mut stream = raw_tls(&site).await;
	let head = format!(
		"POST /api/login HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: {}\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{{",
		site.port, site.base
	);
	stream.write_all(head.as_bytes()).await.unwrap();
	let mut received = Vec::new();
	let read = tokio::time::timeout(Duration::from_secs(20), stream.read_to_end(&mut received));
	assert!(read.await.is_ok(), "切られないまま残っている");
	assert!(String::from_utf8_lossy(&received).starts_with("HTTP/1.1 408"));
}

#[tokio::test]
async fn oversized_and_malformed_bodies_are_refused() {
	let site = Site::open().await;
	let user = site.login().await;
	let big = json!({"hash": "x".repeat(70 * 1024), "changes": {}});
	let refused = site.call(&user, "/api/config/preview", Some(big)).await;
	assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
	let refused = site
		.call(
			&user,
			&Site::guild_path("operate"),
			Some(json!({"op": "format_disk"})),
		)
		.await;
	assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn restart_is_signalled_only_when_supervised() {
	let site = Site::open().await;
	let user = site.login().await;
	let status = site.ok(&user, "/api/status", None).await;
	assert_eq!(status["can_restart"], true);
	assert_eq!(status["workers"].as_array().unwrap().len(), 2);
	let accepted = site.call(&user, "/api/restart", Some(json!({}))).await;
	assert_eq!(accepted.status(), StatusCode::ACCEPTED);
	assert!(*site.restart.borrow());

	let site = Site::open_with("127.0.0.0/8", false).await;
	let user = site.login().await;
	let refused = site.call(&user, "/api/restart", Some(json!({}))).await;
	assert_eq!(refused.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn stopping_closes_idle_connections_soon() {
	let site = Site::open().await;
	let user = site.login().await;
	site.ok(&user, "/api/overview", None).await;
	// 何も送らない接続を残しておく
	let _idle = TcpStream::connect(("127.0.0.1", site.port)).await.unwrap();
	tokio::time::sleep(Duration::from_millis(50)).await;
	let started = std::time::Instant::now();
	site.stop.send_replace(true);
	site.task.await.unwrap();
	assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test(start_paused = true)]
async fn snapshots_do_not_pile_up() {
	let env = Env::new();
	let a = vid('a');
	env.set_videos(&[&a]);
	env.play(&watch_url(&a));
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	env.barrier().await;
	// アクターを通さずに、メールボックスの空きで問い合わせの数を見る
	let sender = env.registry.existing_sender(guild()).unwrap();
	let full = sender.max_capacity();
	let snapshots = Snapshots::default();
	// 音声の操作が返らず、アクターが止まっている
	env.audio.hold_disconnect();
	let (reply, _result) = tokio::sync::oneshot::channel();
	env.handle()
		.try_send(GuildMessage::Operate {
			operation: Operation::Leave { keep_queue: true },
			reply,
		})
		.unwrap();
	settle().await;
	for _ in 0..5 {
		let found = snapshots.read(&env.registry, &[guild()]).await;
		assert_eq!(found[&guild()], Reading::Busy);
	}
	assert_eq!(sender.capacity(), full - 1);
}

/// 応答待ちの後に届いた古い写しを、次の読み取りで返さないこと。
#[tokio::test(start_paused = true)]
async fn late_snapshot_is_not_shown_as_the_current_state() {
	let env = Env::new();
	let (a, b) = (vid('a'), vid('b'));
	env.set_videos(&[&a, &b]);
	env.play(&watch_url(&a));
	wait_until("再生の開始", || started(&env.audio, &a)).await;
	env.barrier().await;
	let snapshots = Snapshots::default();
	env.audio.hold_disconnect();
	let (reply, _result) = tokio::sync::oneshot::channel();
	env.handle()
		.try_send(GuildMessage::Operate {
			operation: Operation::Leave { keep_queue: false },
			reply,
		})
		.unwrap();
	settle().await;
	let found = snapshots.read(&env.registry, &[guild()]).await;
	assert_eq!(found[&guild()], Reading::Busy);
	// アクターが動き出して前の問い合わせに答えた後、別の曲を始める
	env.audio.release_disconnect();
	env.barrier().await;
	env.play(&watch_url(&b));
	wait_until("次の曲の開始", || started(&env.audio, &b)).await;
	env.barrier().await;
	let found = snapshots.read(&env.registry, &[guild()]).await;
	let Reading::Ready(shot) = &found[&guild()] else {
		panic!("{found:?}");
	};
	assert_eq!(shot.state, PlayerState::Playing);
	assert_eq!(
		shot.track.as_ref().map(|track| &track.title),
		Some(&title(&b))
	);
}

/// 画面を開いたままの読み取りではログインの期限が延びず、変更を伴う要求では延びること。
#[tokio::test]
async fn only_changes_keep_the_login_alive() {
	let site = Site::open().await;
	let user = site.login().await;
	let send = |method: Method, path: &str| {
		let request = axum::http::Request::builder()
			.method(method)
			.uri(path)
			.header("host", format!("127.0.0.1:{}", site.port))
			.header("origin", &site.base)
			.header("cookie", &user.cookie)
			.header("x-csrf-token", &user.csrf)
			.header("content-type", "application/json")
			.body(Body::from("{}"))
			.unwrap();
		let answered = site.router.clone().oneshot(request);
		async move { answered.await.unwrap().status() }
	};
	let hours = |hours: u64| Duration::from_secs(hours * 60 * 60);
	tokio::time::pause();
	tokio::time::advance(hours(11)).await;
	let changed = send(Method::POST, "/api/config/rollback/dismiss").await;
	assert_eq!(changed, StatusCode::OK);
	tokio::time::advance(hours(11)).await;
	assert_eq!(send(Method::GET, "/api/session").await, StatusCode::OK);
	assert_eq!(send(Method::GET, "/api/overview").await, StatusCode::OK);
	tokio::time::advance(hours(2)).await;
	assert_eq!(
		send(Method::GET, "/api/session").await,
		StatusCode::UNAUTHORIZED
	);
}

/// 返事を読まずに要求を重ねる接続を、いつまでも残さないこと。
#[tokio::test]
async fn unread_answers_do_not_hold_connections() {
	/// 送る側と受ける側の溜めに収まりきらない数
	const REQUESTS: usize = 200;
	let site = Site::open().await;
	let mut stream = raw_tls(&site).await;
	let request = format!(
		"GET /app.js HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n",
		site.port
	);
	stream
		.write_all(request.repeat(REQUESTS).as_bytes())
		.await
		.unwrap();
	stream.flush().await.unwrap();
	tokio::time::sleep(Duration::from_secs(15)).await;
	// 切られていれば、残りの返事は届かない
	let mut received = Vec::new();
	let _ = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut received)).await;
	let answers = String::from_utf8_lossy(&received)
		.matches("HTTP/1.1 200")
		.count();
	assert!(answers < REQUESTS, "{answers} 件の返事が届いた");
}

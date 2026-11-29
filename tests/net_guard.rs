//! LAN のアドレスへ要求を送らない HTTP の Client (net::guard) の試験。
//!
//! - アドレスの判定と URL の確認は通信なしで試す
//! - 名前の解決と転送は 127.0.0.1 の小さな axum のサーバーで試す
//! - 試験のサーバーは 127.0.0.1 にあるため、転送の試験では 127.0.0.1 だけを通すフィルタを注入する
//! - 要求はすべて `GuardedClient::get` で作る (最初の URL の確かめを通す)

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use axum::extract::State;
use axum::http::{header, StatusCode, Uri};
use axum::response::Response;
use axum::Router;
use tokio::task::JoinHandle;
use watapachi_bot::net::guard::{
	blocked_cause, check_url, guarded_client, is_blocked_ip, AddressFilter, GuardError,
	GuardedClient,
};

/// 試験のサーバーのアドレス (127.0.0.1)。
const LOOPBACK: IpAddr = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);

/// ring の暗号プロバイダを入れてから、守りの付いた Client を作る。
///
/// - reqwest は暗号プロバイダを持たない設定のため、入れずに作ると panic する
/// - 2 回目以降の登録の失敗は、入っていることに変わりがないため無視する
fn client(filter: AddressFilter, max_redirects: u32) -> GuardedClient {
	let _ = rustls::crypto::ring::default_provider().install_default();
	guarded_client(filter, max_redirects).unwrap()
}

/// 127.0.0.1 だけを通し、ほかは本番と同じに判定するフィルタ。
fn loopback_server_only() -> AddressFilter {
	AddressFilter::new(|ip| ip != LOOPBACK && is_blocked_ip(ip))
}

/// 最初の 1 回の判定 (`get` の中の最初の URL の確かめ) だけ通し、その後は本番と同じに判定するフィルタ。
///
/// - IP の直書きの試験のサーバーへの最初の要求は名前の解決を通らないため、判定はその 1 回だけになる
/// - 転送先の名前の解決の結果は本番の判定で断られる
fn first_check_only() -> AddressFilter {
	let calls = AtomicU32::new(0);
	AddressFilter::new(move |ip| calls.fetch_add(1, Ordering::SeqCst) > 0 && is_blocked_ip(ip))
}

/// 文字列から URL を作る。例: `parse("http://localhost:9/")`
fn parse(url: &str) -> reqwest::Url {
	url.parse().unwrap()
}

/// 転送の試験のサーバーの状態。
struct Shared {
	/// 転送の行き先。None なら自分自身の `/loop` へ転送する
	location: Option<String>,
	/// 自分自身へ転送する残りの回数。0 になったら 200 を返す
	remaining: AtomicU32,
	/// 受けた要求の数
	hits: AtomicU32,
	addr: SocketAddr,
}

/// 302 の Location を返す試験のサーバー。破棄すると停止する。
struct RedirectServer {
	shared: Arc<Shared>,
	task: JoinHandle<()>,
}

/// すべてのパスを受ける処理。行き先が決まっていればそこへ、無ければ自分自身へ転送する。
async fn redirect_handle(State(shared): State<Arc<Shared>>, _uri: Uri) -> Response {
	shared.hits.fetch_add(1, Ordering::SeqCst);
	let location = match &shared.location {
		Some(location) => location.clone(),
		None => {
			let left = shared.remaining.load(Ordering::SeqCst);
			if left == 0 {
				return Response::builder()
					.status(StatusCode::OK)
					.body(axum::body::Body::from("ok"))
					.unwrap();
			}
			shared.remaining.store(left - 1, Ordering::SeqCst);
			format!("http://{}/loop", shared.addr)
		}
	};
	Response::builder()
		.status(StatusCode::FOUND)
		.header(header::LOCATION, location)
		.body(axum::body::Body::empty())
		.unwrap()
}

impl RedirectServer {
	/// 127.0.0.1 の空きポートで起動する。`location` が None なら自分自身へ `self_hops` 回転送する。
	async fn spawn(location: Option<String>, self_hops: u32) -> Self {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let shared = Arc::new(Shared {
			location,
			remaining: AtomicU32::new(self_hops),
			hits: AtomicU32::new(0),
			addr,
		});
		let app = Router::new()
			.fallback(redirect_handle)
			.with_state(Arc::clone(&shared));
		let task = tokio::spawn(async move {
			let _ = axum::serve(listener, app).await;
		});
		Self { shared, task }
	}

	/// `location` へ転送するサーバーを起動する。例: `RedirectServer::start("http://10.1.2.3/x").await`
	async fn start(location: &str) -> Self {
		Self::spawn(Some(location.to_owned()), 0).await
	}

	/// 自分自身へ `hops` 回転送してから 200 を返すサーバーを起動する。
	async fn looping(hops: u32) -> Self {
		Self::spawn(None, hops).await
	}

	/// 最初に要求する URL。
	fn url(&self) -> String {
		format!("http://{}/start", self.shared.addr)
	}

	/// 受けた要求の数。
	fn hits(&self) -> u32 {
		self.shared.hits.load(Ordering::SeqCst)
	}
}

impl Drop for RedirectServer {
	fn drop(&mut self) {
		self.task.abort();
	}
}

#[test]
fn blocked_ranges() {
	for ip in [
		"127.0.0.1",
		"10.0.0.1",
		"172.16.0.1",
		"172.31.255.255",
		"192.168.0.10",
		"169.254.1.1",
		"100.64.0.1",
		"0.0.0.0",
		"255.255.255.255",
		"224.0.0.1",
		"::1",
		"::",
		"fc00::1",
		"fd12::1",
		"fe80::1",
		"::ffff:192.168.0.1",
		"ff02::1",
	] {
		assert!(is_blocked_ip(ip.parse().unwrap()), "{ip}");
	}
	for ip in ["1.1.1.1", "172.32.0.1", "100.128.0.1", "2606:4700::1111"] {
		assert!(!is_blocked_ip(ip.parse().unwrap()), "{ip}");
	}
}

#[test]
fn reserved_and_embedded_ranges() {
	for ip in [
		// 0.0.0.0/8 の 0.0.0.0 以外
		"0.1.2.3",
		// 範囲の端
		"100.127.255.255",
		"127.255.255.255",
		"169.254.255.255",
		"192.168.255.255",
		"10.255.255.255",
		// IETF の割り当て・文書用・ベンチマーク
		"192.0.0.1",
		"192.0.2.1",
		"198.18.0.1",
		"198.19.255.255",
		"198.51.100.1",
		"203.0.113.1",
		// マルチキャストと予約
		"239.255.255.250",
		"240.0.0.1",
		// IPv4 射影・IPv4 互換・NAT64・6to4 に埋め込んだ LAN のアドレス
		"::ffff:127.0.0.1",
		"::ffff:10.0.0.1",
		"::127.0.0.1",
		"::192.168.0.1",
		"64:ff9b::a00:1",
		"2002:c0a8:1::1",
		// 6to4 の中継のエニーキャスト (192.88.99.0/24) の両端
		"192.88.99.0",
		"192.88.99.255",
		// IETF のプロトコルの割り当て (2001::/23) の両端、Teredo、ORCHID
		"2001::",
		"2001::1",
		"2001:0:4136:e378::1",
		"2001:10::1",
		"2001:20::1",
		"2001:1ff:ffff:ffff:ffff:ffff:ffff:ffff",
		// SIIT の IPv4 翻訳 (::ffff:0:0:0/96) は埋め込みが公開のアドレスでも断る
		"::ffff:0:0:0",
		"::ffff:0:808:808",
		"::ffff:0:a00:1",
		"::ffff:0:ffff:ffff",
		// NAT64 のローカル用・破棄用・文書用・サイトローカル (廃止)
		"64:ff9b:1::1",
		"100::1",
		"2001:db8::1",
		"3fff::1",
		"fec0::1",
		"febf::1",
	] {
		assert!(is_blocked_ip(ip.parse().unwrap()), "{ip}");
	}
	for ip in [
		"8.8.8.8",
		"9.255.255.255",
		"11.0.0.1",
		"100.63.255.255",
		"126.255.255.255",
		"128.0.0.1",
		"169.253.255.255",
		"172.15.255.255",
		"192.167.255.255",
		"192.169.0.1",
		"198.17.255.255",
		"198.20.0.1",
		"223.255.255.255",
		// 192.88.99.0/24 の両隣
		"192.88.98.255",
		"192.88.100.0",
		// 2001::/23 のすぐ上 (APNIC の割り当て)
		"2001:200::1",
		// SIIT の範囲のすぐ隣の IPv4 射影 (公開のアドレス)
		"::ffff:8.8.8.8",
		"64:ff9b::808:808",
		"2002:808:808::1",
		"2001:4860:4860::8888",
	] {
		assert!(!is_blocked_ip(ip.parse().unwrap()), "{ip}");
	}
}

#[test]
fn ip_literal_and_credentials_are_checked_before_sending() {
	let filter = AddressFilter::production();
	assert!(matches!(
		check_url(&"http://192.168.0.10/a.mp3".parse().unwrap(), &filter),
		Err(GuardError::Blocked(_))
	));
	assert!(matches!(
		check_url(&"http://[::1]/a".parse().unwrap(), &filter),
		Err(GuardError::Blocked(_))
	));
	assert!(matches!(
		check_url(&"ftp://example.com/a".parse().unwrap(), &filter),
		Err(GuardError::Scheme)
	));
	assert!(matches!(
		check_url(&"https://u:p@example.com/a".parse().unwrap(), &filter),
		Err(GuardError::Credentials)
	));
}

#[test]
fn check_url_details() {
	let filter = AddressFilter::production();
	// 公開のアドレスと名前は通す (名前は解決のときに確かめる)
	assert!(check_url(&"https://example.com/a.mp3".parse().unwrap(), &filter).is_ok());
	assert!(check_url(&"http://1.1.1.1/a".parse().unwrap(), &filter).is_ok());
	assert!(check_url(&"https://[2606:4700::1111]/a".parse().unwrap(), &filter).is_ok());
	// 利用者名だけ・パスワードだけでも断る
	assert!(matches!(
		check_url(&"https://u@example.com/a".parse().unwrap(), &filter),
		Err(GuardError::Credentials)
	));
	assert!(matches!(
		check_url(&"https://:p@example.com/a".parse().unwrap(), &filter),
		Err(GuardError::Credentials)
	));
	// URL の解釈で IPv4 に直る書き方 (16 進・省略形) も断る
	assert!(matches!(
		check_url(&"http://0x7f.1/a".parse().unwrap(), &filter),
		Err(GuardError::Blocked(ip)) if ip == LOOPBACK
	));
	assert!(matches!(
		check_url(&"http://2130706433/a".parse().unwrap(), &filter),
		Err(GuardError::Blocked(ip)) if ip == LOOPBACK
	));
	// IPv4 射影の IPv6 は射影のまま返す
	assert!(matches!(
		check_url(&"http://[::ffff:10.0.0.1]/a".parse().unwrap(), &filter),
		Err(GuardError::Blocked(_))
	));
	assert!(matches!(
		check_url(&"file:///C:/a.mp3".parse().unwrap(), &filter),
		Err(GuardError::Scheme)
	));
	// 注入したフィルタに従う
	let allow_all = AddressFilter::new(|_| false);
	assert!(check_url(&"http://192.168.0.10/a".parse().unwrap(), &allow_all).is_ok());
}

#[tokio::test]
async fn get_rejects_ip_literals_without_sending() {
	let client = client(AddressFilter::production(), 5);
	for url in ["http://192.168.0.10/a.mp3", "http://[::1]/"] {
		assert!(
			matches!(client.get(&parse(url)), Err(GuardError::Blocked(_))),
			"{url}"
		);
		assert!(
			matches!(client.check(&parse(url)), Err(GuardError::Blocked(_))),
			"{url}"
		);
	}
	// 試験のサーバー (127.0.0.1) へも、本番の判定では要求を作らず何も届かない
	let server = RedirectServer::looping(0).await;
	let result = client.get(&parse(&server.url()));
	assert!(
		matches!(result, Err(GuardError::Blocked(ip)) if ip == LOOPBACK),
		"{result:?}"
	);
	assert!(matches!(
		client.get(&parse("ftp://example.com/a")),
		Err(GuardError::Scheme)
	));
	assert!(matches!(
		client.get(&parse("https://u:p@example.com/a")),
		Err(GuardError::Credentials)
	));
	assert_eq!(server.hits(), 0);
}

#[tokio::test]
async fn name_resolving_to_a_blocked_address_fails() {
	// localhost は 127.0.0.1 に解決される。本番のフィルタでは送られない
	let client = client(AddressFilter::production(), 5);
	let error = client
		.get(&parse("http://localhost:9/"))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert!(blocked_cause(&error).is_some());
}

#[tokio::test]
async fn name_resolving_to_an_allowed_address_is_sent() {
	// 127.0.0.1 を通すフィルタなら、localhost の名前で試験のサーバーへ届く
	let server = RedirectServer::looping(0).await;
	let client = client(loopback_server_only(), 5);
	let url = server.url().replace("127.0.0.1", "localhost");
	let response = client.get(&parse(&url)).unwrap().send().await.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn redirect_to_a_blocked_address_fails() {
	// 試験のサーバー (127.0.0.1) だけを通すフィルタ。転送先の 10.1.2.3 は断る
	let server = RedirectServer::start("http://10.1.2.3/x").await;
	let client = client(loopback_server_only(), 5);
	let error = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert_eq!(blocked_cause(&error), Some("10.1.2.3".parse().unwrap()));
	assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn redirect_to_a_name_resolving_to_a_blocked_address_fails() {
	// 転送先の名前を解決した結果も確かめる (localhost は ::1 か 127.0.0.1 で、本番の判定で断る)
	// - 最初の URL (127.0.0.1 の直書き) の確かめだけを通し、転送先の名前の解決は本番の判定にする
	let server = RedirectServer::start("http://localhost:9/x").await;
	let client = client(first_check_only(), 5);
	let error = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert!(blocked_cause(&error).is_some(), "{error:?}");
	assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn redirect_with_a_bad_scheme_or_credentials_fails() {
	let server = RedirectServer::start("ftp://example.com/x").await;
	let client = client(loopback_server_only(), 5);
	let error = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert!(error.is_redirect(), "{error:?}");
	assert_eq!(blocked_cause(&error), None);

	let server = RedirectServer::start("https://u:p@example.com/x").await;
	let error = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert!(error.is_redirect(), "{error:?}");
	assert_eq!(blocked_cause(&error), None);
	assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn too_many_redirects_fail() {
	// 自分自身へ 6 回転送するサーバー。max_redirects = 5 なら失敗する
	let server = RedirectServer::looping(6).await;
	let client = client(loopback_server_only(), 5);
	let error = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap_err();
	assert!(error.is_redirect(), "{error:?}");
	assert_eq!(blocked_cause(&error), None);
	// 最初の要求と 5 回の転送で 6 回受け、6 回目の転送は追わない
	assert_eq!(server.hits(), 6);
}

#[tokio::test]
async fn redirects_up_to_the_limit_are_followed() {
	let server = RedirectServer::looping(5).await;
	let client = client(loopback_server_only(), 5);
	let response = client
		.get(&parse(&server.url()))
		.unwrap()
		.send()
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	assert_eq!(server.hits(), 6);
}

#[tokio::test]
async fn environment_proxy_is_not_used() {
	// 環境変数の代理 (proxy) を使うと、名前の解決を通らずに代理が要求を中継してしまう。
	// 代理役のサーバーへ届かず、名前の解決で失敗することを確かめる
	let proxy = RedirectServer::looping(0).await;
	let proxy_url = format!("http://{}", proxy.shared.addr);
	// Windows の環境変数の操作はスレッド安全。この試験の外では代理の変数を読まない
	std::env::set_var("HTTP_PROXY", &proxy_url);
	std::env::set_var("http_proxy", &proxy_url);
	std::env::set_var("ALL_PROXY", &proxy_url);
	let client = client(loopback_server_only(), 5);
	std::env::remove_var("HTTP_PROXY");
	std::env::remove_var("http_proxy");
	std::env::remove_var("ALL_PROXY");
	let result = client
		.get(&parse("http://guard-test.invalid/a"))
		.unwrap()
		.send()
		.await;
	assert!(result.is_err(), "{result:?}");
	assert_eq!(proxy.hits(), 0);
}

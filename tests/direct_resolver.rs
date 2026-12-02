//! 音声ファイルの直リンクの解決 (`resolver::direct`) の試験。
//!
//! - 試験のサーバー (RangeServer) は 127.0.0.1 で動くため、loopback を通すフィルタを渡す
//! - 「断る」試験だけ本番のフィルタを使う
//! - 添付の試験は Discord の代わりに `FakeAttachments` を渡す

#[path = "support/range_server.rs"]
mod range_server;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::{header, StatusCode};
use axum::response::Response;
use axum::Router;
use tempfile::TempDir;
use twilight_model::id::Id;
use watapachi_bot::config::{DbConfig, DirectConfig, PlaybackConfig};
use watapachi_bot::db::{cache, Database};
use watapachi_bot::domain::{
	AttachmentParts, AttachmentRef, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey,
};
use watapachi_bot::gateway::attachments::{AttachmentSource, HistoryAccess};
use watapachi_bot::net::guard::{guarded_client, is_blocked_ip, AddressFilter};
use watapachi_bot::resolver::direct::{
	classify_type, has_audio_signature, title_from, DirectResolver, TypeClass,
};

use range_server::RangeServer;

/// 先頭が ID3 の音声らしいデータを作る。型なしの判定を通すために使う。
fn mp3_data(len: usize) -> Vec<u8> {
	let mut data = vec![0u8; len];
	data[..3].copy_from_slice(b"ID3");
	data
}

/// 試験の一式。TempDir は DB ファイルのために保持する。
struct Fixture {
	resolver: DirectResolver,
	attachments: Arc<FakeAttachments>,
	db: Database,
	_dir: TempDir,
}

/// Discord の代わり。権限の有無と取り直しの結果を差し替え、取り直しの回数を数える。
struct FakeAttachments {
	access: Mutex<HistoryAccess>,
	result: Mutex<Result<AttachmentRef, ResolveError>>,
	fetches: AtomicUsize,
	delay: Mutex<Duration>,
}

impl FakeAttachments {
	fn new() -> Self {
		Self {
			access: Mutex::new(HistoryAccess::Allowed),
			result: Mutex::new(Err(ResolveError::Unavailable)),
			fetches: AtomicUsize::new(0),
			delay: Mutex::new(Duration::ZERO),
		}
	}

	fn set_result(&self, result: Result<AttachmentRef, ResolveError>) {
		*self.result.lock().unwrap() = result;
	}

	fn fetches(&self) -> usize {
		self.fetches.load(Ordering::SeqCst)
	}
}

#[async_trait]
impl AttachmentSource for FakeAttachments {
	async fn history_access(&self, _channel: watapachi_bot::domain::ChannelId) -> HistoryAccess {
		*self.access.lock().unwrap()
	}

	async fn fetch(&self, _parts: &AttachmentParts) -> Result<AttachmentRef, ResolveError> {
		self.fetches.fetch_add(1, Ordering::SeqCst);
		let delay = *self.delay.lock().unwrap();
		if !delay.is_zero() {
			tokio::time::sleep(delay).await;
		}
		self.result.lock().unwrap().clone()
	}
}

fn playback() -> PlaybackConfig {
	PlaybackConfig {
		chunk_size_bytes: 1_048_576,
		initial_chunk_size_bytes: 262_144,
		chunk_fetch_timeout_secs: 15,
		chunk_fetch_attempts: 3,
		url_refresh_margin_secs: 300,
		available_wait_max_secs: 60,
		prefetch_tracks: 2,
		slow_notice_secs: 20,
		position_save_interval_secs: 5,
		skip_streak_limit: 3,
		skip_streak_reset_secs: 30,
		linger_secs: 30,
		pipe_format: "bestaudio".to_owned(),
	}
}

/// 解決器を作る。`filter` と `config` を指定する。
fn build(filter: AddressFilter, config: DirectConfig) -> Fixture {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	let dir = tempfile::tempdir().unwrap();
	let db = Database::open(
		&dir.path().join("t.db"),
		&DbConfig {
			batch_size: 16,
			read_connections: 2,
			writer_queue: 64,
		},
	)
	.unwrap();
	let client = guarded_client(filter, config.max_redirects).unwrap();
	let attachments = Arc::new(FakeAttachments::new());
	Fixture {
		resolver: DirectResolver::new(
			client,
			config,
			playback(),
			db.handles.clone(),
			attachments.clone(),
		),
		attachments,
		db,
		_dir: dir,
	}
}

/// loopback を通すフィルタで解決器を作る。
fn resolver() -> Fixture {
	build(
		AddressFilter::new(|ip| !ip.is_loopback() && is_blocked_ip(ip)),
		DirectConfig::default(),
	)
}

fn key(url: &str) -> TrackKey {
	TrackKey(url.to_owned())
}

/// 失敗の符号を取り出す。
fn code_of(result: Result<ResolvedStream, ResolveError>) -> ResolveErrorCode {
	match result {
		Err(ResolveError::Worker { code, .. }) => code,
		other => panic!("符号付きの失敗ではない: {other:?}"),
	}
}

#[tokio::test]
async fn audio_with_range_is_accepted() {
	let server = RangeServer::start(mp3_data(5000)).await;
	server.set_content_type(Some("audio/mpeg"));
	let f = resolver();
	let stream = f
		.resolver
		.resolve_direct(&key(&server.url("/dir/My%20Song.mp3?sig=1")))
		.await
		.unwrap();
	assert_eq!(stream.filesize, 5000);
	assert_eq!(stream.title, "My Song.mp3");
	assert_eq!(stream.format_id, "direct");
	assert_eq!(stream.protocol, "https");
	assert_eq!(stream.expires_at, None);
	assert_eq!(stream.available_at, None);
	assert_eq!(stream.duration_s, None);
	assert!(!stream.is_live);
	assert!(stream.http_headers.is_empty());
	assert_eq!(server.ranges(), vec![(0, 15)]);
}

#[tokio::test]
async fn content_disposition_names_the_title() {
	let server = RangeServer::start(mp3_data(100)).await;
	server.set_content_disposition(Some("attachment; filename*=UTF-8''%E6%9B%B2.flac"));
	let f = resolver();
	let stream = f
		.resolver
		.resolve_direct(&key(&server.url("/x.bin")))
		.await
		.unwrap();
	assert_eq!(stream.title, "曲.flac");
}

#[tokio::test]
async fn ignored_range_is_no_range() {
	let server = RangeServer::start(vec![0u8; 100]).await;
	server.set_ignore_range(true);
	let f = resolver();
	let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
	assert_eq!(code_of(result), ResolveErrorCode::NoRange);
}

#[tokio::test]
async fn documents_are_not_audio() {
	let f = resolver();
	for kind in ["text/html; charset=utf-8", "application/json", "image/png"] {
		let server = RangeServer::start(vec![0u8; 100]).await;
		server.set_content_type(Some(kind));
		let result = f.resolver.resolve_direct(&key(&server.url("/a"))).await;
		assert_eq!(code_of(result), ResolveErrorCode::NotAudio, "{kind}");
	}
	server_accepts_audio_types().await;
}

/// 音声の型、型なし・汎用の型と署名の組の判定を確かめる。
async fn server_accepts_audio_types() {
	let f = resolver();
	let cases: [(Option<&str>, &[u8], Option<ResolveErrorCode>); 8] = [
		(
			Some("application/octet-stream"),
			b"ID3\x04\0\0\0\0\0\0",
			None,
		),
		(
			Some("application/octet-stream"),
			b"<!DOCTYPE html>",
			Some(ResolveErrorCode::NotAudio),
		),
		(None, b"fLaC\0\0\0\0", None),
		(
			None,
			b"plain text, not audio",
			Some(ResolveErrorCode::NotAudio),
		),
		(Some("application/ogg"), b"\0\0\0\0", None),
		(
			Some("image/png"),
			b"PNG data",
			Some(ResolveErrorCode::NotAudio),
		),
		(Some("video/mp4"), b"\0\0\0\0", None),
		(Some("audio/mpeg"), b"\0\0\0\0", None),
	];
	for (kind, head, expected) in cases {
		let mut data = head.to_vec();
		data.resize(200, 0);
		let server = RangeServer::start(data).await;
		server.set_content_type(kind);
		let result = f.resolver.resolve_direct(&key(&server.url("/a"))).await;
		match expected {
			None => assert!(result.is_ok(), "{kind:?} {head:?}: {result:?}"),
			Some(code) => assert_eq!(code_of(result), code, "{kind:?} {head:?}"),
		}
	}
}

/// 取れない状態コードは、YouTube の文面や Bot 側の問題の文面でなく、直リンクに届かない扱いにすること。
#[tokio::test]
async fn status_codes_map_to_unreachable() {
	let f = resolver();
	for status in [404, 410, 403, 401, 416, 500, 503] {
		let server = RangeServer::start(vec![0u8; 100]).await;
		server.fail_status(status, 1);
		let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
		assert_eq!(
			code_of(result),
			ResolveErrorCode::DirectUnreachable,
			"status {status}"
		);
	}
}

/// 接続を拒まれた、名前を解決できない URL は、届かない扱いにすること (時間切れと断ったアドレスは別)。
#[tokio::test]
async fn transport_failures_map_to_unreachable() {
	let f = resolver();
	// 使っていないポートを得て、接続を拒ませる
	let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	let addr = listener.local_addr().unwrap();
	drop(listener);
	let refused = f
		.resolver
		.resolve_direct(&key(&format!("http://{addr}/a.mp3")))
		.await;
	assert_eq!(code_of(refused), ResolveErrorCode::DirectUnreachable);

	// .invalid は名前の解決が必ず失敗する
	let unknown = f
		.resolver
		.resolve_direct(&key("http://no-such-host.invalid/a.mp3"))
		.await;
	assert_eq!(code_of(unknown), ResolveErrorCode::DirectUnreachable);
}

#[tokio::test]
async fn disabled_config_refuses() {
	let server = RangeServer::start(vec![0u8; 100]).await;
	let config = DirectConfig {
		enabled: false,
		..DirectConfig::default()
	};
	let f = build(AddressFilter::new(|_| false), config);
	let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
	assert_eq!(code_of(result), ResolveErrorCode::DirectDisabled);
	assert!(server.requests().is_empty());
}

#[tokio::test]
async fn blocked_address_is_reported() {
	let server = RangeServer::start(vec![0u8; 100]).await;
	let f = build(AddressFilter::production(), DirectConfig::default());
	let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
	assert_eq!(code_of(result), ResolveErrorCode::Blocked);
	assert!(server.requests().is_empty());
}

#[tokio::test]
async fn non_http_scheme_is_unsupported() {
	let f = resolver();
	let result = f
		.resolver
		.resolve_direct(&key("ftp://example.com/a.mp3"))
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::UnsupportedUrl);
}

#[test]
fn type_classes_and_signatures() {
	assert_eq!(classify_type(Some("text/plain")), TypeClass::Other);
	assert_eq!(classify_type(Some("Application/PDF")), TypeClass::Other);
	assert_eq!(classify_type(Some("audio/ogg")), TypeClass::Audio);
	assert_eq!(classify_type(Some("application/ogg")), TypeClass::Audio);
	assert_eq!(
		classify_type(Some(" Application/Octet-Stream ; x=1")),
		TypeClass::Sniff
	);
	assert_eq!(classify_type(None), TypeClass::Sniff);
	assert!(has_audio_signature(&[0xFF, 0xFB, 0x90, 0x00]));
	assert!(has_audio_signature(&[0xFF, 0xF1, 0x50, 0x80]));
	assert!(!has_audio_signature(&[0xFF, 0x1B]));
	assert!(has_audio_signature(b"RIFF\0\0\0\0WAVEfmt "));
	assert!(!has_audio_signature(b"RIFF\0\0\0\0AVI LIST"));
	assert!(has_audio_signature(b"\0\0\0 ftypM4A "));
	assert!(has_audio_signature(&[0x1A, 0x45, 0xDF, 0xA3, 0x01]));
	assert!(has_audio_signature(b"OggS\0"));
	assert!(!has_audio_signature(b""));
	assert!(!has_audio_signature(b"ID"));
}

#[test]
fn title_falls_back_in_order() {
	let url: reqwest::Url = "https://cdn.example.com/a/b%20c.mp3?x=1".parse().unwrap();
	assert_eq!(title_from(None, &url), "b c.mp3");
	assert_eq!(
		title_from(Some("attachment; filename=\"plain.ogg\""), &url),
		"plain.ogg"
	);
	assert_eq!(
		title_from(
			Some("attachment; filename=\"plain.ogg\"; filename*=UTF-8''%E6%9B%B2.ogg"),
			&url
		),
		"曲.ogg"
	);
	let root: reqwest::Url = "https://cdn.example.com/".parse().unwrap();
	assert_eq!(title_from(None, &root), "cdn.example.com");
}

/// 決まった応答を返すだけの小さなサーバーを起動し、URL を返す。
async fn canned_server(status: StatusCode, headers: Vec<(&'static str, String)>) -> String {
	let app = Router::new().fallback(move || {
		let headers = headers.clone();
		async move {
			let mut builder = Response::builder().status(status);
			for (name, value) in headers {
				builder = builder.header(name, value);
			}
			builder.body(axum::body::Body::empty()).unwrap()
		}
	});
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	tokio::spawn(async move {
		let _ = axum::serve(listener, app).await;
	});
	format!("http://{addr}/a.mp3")
}

/// loopback だけを通すフィルタ。
fn loopback_only() -> AddressFilter {
	AddressFilter::new(|ip| !ip.is_loopback() && is_blocked_ip(ip))
}

#[tokio::test]
async fn partial_content_without_a_usable_length_is_no_range() {
	let f = resolver();
	for range in [None, Some("bytes 0-0/*"), Some("garbage")] {
		let headers = range
			.map(|v| vec![(header::CONTENT_RANGE.as_str(), v.to_owned())])
			.unwrap_or_default();
		let url = canned_server(StatusCode::PARTIAL_CONTENT, headers).await;
		let result = f.resolver.resolve_direct(&key(&url)).await;
		assert_eq!(code_of(result), ResolveErrorCode::NoRange, "{range:?}");
	}
}

#[tokio::test]
async fn empty_file_is_not_audio() {
	let f = resolver();
	let url = canned_server(
		StatusCode::PARTIAL_CONTENT,
		vec![(header::CONTENT_RANGE.as_str(), "bytes 0-0/0".to_owned())],
	)
	.await;
	let result = f.resolver.resolve_direct(&key(&url)).await;
	assert_eq!(code_of(result), ResolveErrorCode::NotAudio);
}

#[tokio::test]
async fn redirect_to_a_blocked_address_is_blocked() {
	let f = resolver();
	let url = canned_server(
		StatusCode::FOUND,
		vec![(header::LOCATION.as_str(), "http://10.1.2.3/x".to_owned())],
	)
	.await;
	let result = f.resolver.resolve_direct(&key(&url)).await;
	assert_eq!(code_of(result), ResolveErrorCode::Blocked);
}

#[tokio::test]
async fn too_many_redirects_is_a_distinct_error() {
	let config = DirectConfig {
		max_redirects: 2,
		..DirectConfig::default()
	};
	let f = build(loopback_only(), config);
	// 自分自身へ転送し続ける。Location は相対にして、どのポートでも同じ形にする
	let url = canned_server(
		StatusCode::FOUND,
		vec![(header::LOCATION.as_str(), "/a.mp3".to_owned())],
	)
	.await;
	match f.resolver.resolve_direct(&key(&url)).await {
		Err(ResolveError::Worker { code, message }) => {
			assert_eq!(code, ResolveErrorCode::UnsupportedUrl);
			assert!(message.contains("転送が多すぎます"), "{message}");
		}
		other => panic!("想定外: {other:?}"),
	}
}

#[tokio::test]
async fn slow_server_times_out() {
	let server = RangeServer::start(vec![0u8; 100]).await;
	server.set_delay(Duration::from_secs(3));
	let config = DirectConfig {
		probe_timeout_secs: 1,
		..DirectConfig::default()
	};
	let f = build(loopback_only(), config);
	let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
	assert_eq!(result.unwrap_err(), ResolveError::Timeout);
}

#[tokio::test]
async fn content_type_is_normalized_before_checking() {
	let f = resolver();
	let server = RangeServer::start(vec![0u8; 100]).await;
	server.set_content_type(Some(" Audio/MPEG ; x=1"));
	let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn ignored_range_html_is_not_audio_but_audio_is_no_range() {
	let f = resolver();
	let server = RangeServer::start(vec![0u8; 100]).await;
	server.set_ignore_range(true);
	server.set_content_type(Some("text/html"));
	let result = f.resolver.resolve_direct(&key(&server.url("/a"))).await;
	assert_eq!(code_of(result), ResolveErrorCode::NotAudio);
	server.set_content_type(Some("audio/mpeg"));
	let result = f.resolver.resolve_direct(&key(&server.url("/a"))).await;
	assert_eq!(code_of(result), ResolveErrorCode::NoRange);
}

#[test]
fn title_edge_cases() {
	let url: reqwest::Url = "https://cdn.example.com/dir/".parse().unwrap();
	// 末尾が / のパスは最後の部分が空のため、ホストになる
	assert_eq!(title_from(None, &url), "cdn.example.com");
	// filename* が不正な UTF-8 なら filename を使う
	assert_eq!(
		title_from(
			Some("attachment; filename=\"plain.ogg\"; filename*=UTF-8''%FF%FE.ogg"),
			&url
		),
		"plain.ogg"
	);
	// 不正な % はそのまま残す
	let odd: reqwest::Url = "https://a.test/50%25%zz%.mp3".parse().unwrap();
	assert_eq!(title_from(None, &odd), "50%%zz%.mp3");
	// 引用符つきで空白を含む名前
	assert_eq!(
		title_from(Some("attachment; filename=\"a b.mp3\""), &url),
		"a b.mp3"
	);
}

#[test]
fn title_is_sanitized() {
	let url: reqwest::Url = "https://cdn.example.com/dir/".parse().unwrap();
	assert_eq!(
		title_from(Some("attachment; filename=\"../../x.mp3\""), &url),
		"x.mp3"
	);
	assert_eq!(
		title_from(Some("attachment; filename=\"C:\\music\\y.mp3\""), &url),
		"y.mp3"
	);
	assert_eq!(
		title_from(Some("attachment; filename=\"a\u{7}b.mp3\""), &url),
		"ab.mp3"
	);
	assert_eq!(
		title_from(Some("attachment; filename*=UTF-8''..%2F..%2Fz.mp3"), &url),
		"z.mp3"
	);
}

#[test]
fn title_drops_spoofing_chars_and_collapses_spaces() {
	let url: reqwest::Url = "https://cdn.example.com/dir/".parse().unwrap();
	let title = |name: &str| title_from(Some(&format!("attachment; filename=\"{name}\"")), &url);
	assert_eq!(title("a\u{202E}b.mp3"), "ab.mp3");
	assert_eq!(title("a\u{200B}b"), "ab");
	assert_eq!(title("a   b"), "a b");
	assert_eq!(title("a \t\u{FEFF} b\u{00AD}"), "a b");
	assert_eq!(title("a\u{2060}b"), "ab");
	assert_eq!(title("a\u{FE0F}b"), "ab");
	assert_eq!(title("a\u{E0041}b"), "ab");
	assert_eq!(title("a\u{180B}\u{2064}\u{206F}\u{E007F}b"), "ab");
	// 範囲の外の隣の文字は残す
	assert_eq!(title("a\u{2065}\u{FE10}b"), "a\u{2065}\u{FE10}b");
	let long = "x".repeat(300);
	assert_eq!(title(&long).chars().count(), 200);
	// 多バイト文字の途中では切らない
	let wide = "曲".repeat(300);
	assert_eq!(title(&wide), "曲".repeat(200));
	// URL のパスの部分にも同じ整形を当てる
	let spoofed: reqwest::Url = "https://a.test/x%E2%80%AEy.mp3".parse().unwrap();
	assert_eq!(title_from(None, &spoofed), "xy.mp3");
}

/// 試験の添付の識別子 (`discord:10/20/30`)。
fn attachment_key() -> TrackKey {
	TrackKey::attachment(Id::new(10), Id::new(20), Id::new(30))
}

/// 現在の UNIX 秒。
fn now() -> i64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_secs() as i64
}

/// 期限 `ex` を持つ CDN の URL。
fn cdn_url(ex: i64, tag: &str) -> String {
	format!("https://cdn.discordapp.com/attachments/10/20/a.mp3?ex={ex:x}&is=0&hm={tag}")
}

/// 期限 `ex` の URL を持つ、大きさ `size` の添付の参照。
fn attachment(ex: i64, tag: &str, size: u64) -> AttachmentRef {
	AttachmentRef {
		channel: Id::new(10),
		message: Id::new(20),
		id: Id::new(30),
		filename: "a.mp3".to_owned(),
		title: None,
		content_type: Some("audio/mpeg".to_owned()),
		size,
		url: cdn_url(ex, tag),
		duration_secs: Some(12.0),
	}
}

/// 前の解決結果の行を書く。
async fn put_row(f: &Fixture, row: AttachmentRef) {
	let stream = row.to_stream();
	f.db.handles
		.writer
		.run(move |c| cache::put_stream(c, &stream))
		.await
		.unwrap();
}

/// 期限を問わず、キャッシュの行を読む。
async fn read_row(f: &Fixture) -> Option<ResolvedStream> {
	let key = attachment_key();
	f.db.handles
		.reader
		.read(move |c| cache::get_stream(c, &key, 0, 0))
		.await
		.unwrap()
}

#[tokio::test]
async fn fresh_cache_needs_no_discord_request() {
	let f = resolver();
	let ex = now() + 3600;
	put_row(&f, attachment(ex, "old", 100)).await;
	let stream = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await
		.unwrap();
	assert_eq!(f.attachments.fetches(), 0);
	assert_eq!(stream.url, cdn_url(ex, "old"));
	assert_eq!(stream.format_id, "discord");
}

#[tokio::test]
async fn expiring_url_is_refetched_and_cached() {
	let f = resolver();
	// margin (300 秒) の内に期限が来る
	put_row(&f, attachment(now() + 100, "old", 100)).await;
	let new_ex = now() + 86_400;
	f.attachments.set_result(Ok(attachment(new_ex, "new", 100)));
	let stream = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await
		.unwrap();
	assert_eq!(f.attachments.fetches(), 1);
	assert_eq!(stream.url, cdn_url(new_ex, "new"));
	assert_eq!(stream.expires_at, Some(new_ex));
	let row = read_row(&f).await.unwrap();
	assert_eq!(row.url, cdn_url(new_ex, "new"));
	assert_eq!(row.expires_at, Some(new_ex));
}

#[tokio::test]
async fn force_refetches_even_when_fresh() {
	let f = resolver();
	put_row(&f, attachment(now() + 3600, "old", 100)).await;
	let new_ex = now() + 86_400;
	f.attachments.set_result(Ok(attachment(new_ex, "new", 100)));
	let stream = f
		.resolver
		.resolve_attachment(&attachment_key(), true)
		.await
		.unwrap();
	assert_eq!(f.attachments.fetches(), 1);
	assert_eq!(stream.url, cdn_url(new_ex, "new"));
}

#[tokio::test]
async fn deleted_message_or_attachment_is_gone() {
	let f = resolver();
	f.attachments.set_result(Err(ResolveError::Worker {
		code: ResolveErrorCode::AttachmentGone,
		message: "gone".to_owned(),
	}));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::AttachmentGone);

	// メッセージは残っているが、別の添付しか無い
	let mut other = attachment(now() + 86_400, "new", 100);
	other.id = Id::new(31);
	f.attachments.set_result(Ok(other));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::AttachmentGone);
}

#[tokio::test]
async fn missing_permission_skips_without_fetching() {
	let f = resolver();
	put_row(&f, attachment(now() - 10, "old", 100)).await;
	*f.attachments.access.lock().unwrap() = HistoryAccess::Denied;
	f.attachments
		.set_result(Ok(attachment(now() + 86_400, "new", 100)));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::NoHistoryPermission);
	assert_eq!(f.attachments.fetches(), 0);
}

/// 権限を確かめられないときは、権限が無いと決めつけず一時的な失敗にし、Discord に要求しないこと。
#[tokio::test]
async fn unknown_permission_is_a_transient_failure() {
	let f = resolver();
	put_row(&f, attachment(now() - 10, "old", 100)).await;
	*f.attachments.access.lock().unwrap() = HistoryAccess::Unknown;
	f.attachments
		.set_result(Ok(attachment(now() + 86_400, "new", 100)));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(result.unwrap_err(), ResolveError::Unavailable);
	assert_eq!(f.attachments.fetches(), 0);
}

/// 大きさの変わった添付は別のファイルとして、やり直さない「消えた」扱いにすること。
#[tokio::test]
async fn size_change_is_attachment_gone() {
	let f = resolver();
	put_row(&f, attachment(now() + 100, "old", 100)).await;
	f.attachments
		.set_result(Ok(attachment(now() + 86_400, "new", 200)));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::AttachmentGone);
	// 前の行は置き換えない
	assert_eq!(read_row(&f).await.unwrap().filesize, 100);
}

#[tokio::test]
async fn refetched_url_must_pass_the_guard() {
	let f = build(AddressFilter::production(), DirectConfig::default());
	let mut blocked = attachment(now() + 86_400, "new", 100);
	blocked.url = "https://127.0.0.1/a.mp3?ex=7fffffff".to_owned();
	f.attachments.set_result(Ok(blocked));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::Blocked);
	assert!(read_row(&f).await.is_none());

	let mut plain = attachment(now() + 86_400, "new", 100);
	plain.url = "ftp://cdn.discordapp.com/a.mp3".to_owned();
	f.attachments.set_result(Ok(plain));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::UnsupportedUrl);
}

/// 取り直した添付の URL が https でなければ、確認役が http を通しても断り、キャッシュに書かないこと。
#[tokio::test]
async fn refetched_url_must_be_https() {
	let f = resolver();
	let mut plain = attachment(now() + 86_400, "new", 100);
	plain.url = "http://cdn.discordapp.com/attachments/10/20/a.mp3?ex=7fffffff".to_owned();
	f.attachments.set_result(Ok(plain));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::UnsupportedUrl);
	assert!(read_row(&f).await.is_none());
}

#[tokio::test]
async fn disabled_config_refuses_attachments() {
	let config = DirectConfig {
		enabled: false,
		..DirectConfig::default()
	};
	let f = build(loopback_only(), config);
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::DirectDisabled);
	assert_eq!(f.attachments.fetches(), 0);
}

#[tokio::test]
async fn non_attachment_key_is_unsupported() {
	let f = resolver();
	let result = f
		.resolver
		.resolve_attachment(&key("https://a.test/a.mp3"), false)
		.await;
	assert_eq!(code_of(result), ResolveErrorCode::UnsupportedUrl);
	assert_eq!(f.attachments.fetches(), 0);
}

#[tokio::test(start_paused = true)]
async fn slow_fetch_times_out() {
	let config = DirectConfig {
		discord_fetch_timeout_secs: 1,
		..DirectConfig::default()
	};
	let f = build(loopback_only(), config);
	*f.attachments.delay.lock().unwrap() = Duration::from_secs(5);
	f.attachments
		.set_result(Ok(attachment(now() + 86_400, "new", 100)));
	let result = f
		.resolver
		.resolve_attachment(&attachment_key(), false)
		.await;
	assert_eq!(result.unwrap_err(), ResolveError::Timeout);
}

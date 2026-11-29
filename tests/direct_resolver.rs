//! 音声ファイルの直リンクの解決 (`resolver::direct`) の試験。
//!
//! - 試験のサーバー (RangeServer) は 127.0.0.1 で動くため、loopback を通すフィルタを渡す
//! - 「断る」試験だけ本番のフィルタを使う

#[path = "support/range_server.rs"]
mod range_server;

use tempfile::TempDir;
use watapachi_bot::config::{DbConfig, DirectConfig, PlaybackConfig};
use watapachi_bot::db::Database;
use watapachi_bot::domain::{ResolveError, ResolveErrorCode, TrackKey};
use watapachi_bot::net::guard::{guarded_client, is_blocked_ip, AddressFilter};
use watapachi_bot::resolver::direct::{is_document_type, title_from, DirectResolver};

use range_server::RangeServer;

/// 試験の一式。TempDir は DB ファイルのために保持する。
struct Fixture {
	resolver: DirectResolver,
	_db: Database,
	_dir: TempDir,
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
	Fixture {
		resolver: DirectResolver::new(client, config, playback(), db.handles.clone()),
		_db: db,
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
fn code_of(
	result: Result<watapachi_bot::domain::ResolvedStream, ResolveError>,
) -> ResolveErrorCode {
	match result {
		Err(ResolveError::Worker { code, .. }) => code,
		other => panic!("符号付きの失敗ではない: {other:?}"),
	}
}

#[tokio::test]
async fn audio_with_range_is_accepted() {
	let server = RangeServer::start(vec![0u8; 5000]).await;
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
	assert_eq!(server.ranges(), vec![(0, 0)]);
}

#[tokio::test]
async fn content_disposition_names_the_title() {
	let server = RangeServer::start(vec![0u8; 100]).await;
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
	for kind in [Some("application/octet-stream"), None] {
		let server = RangeServer::start(vec![0u8; 100]).await;
		server.set_content_type(kind);
		let result = f.resolver.resolve_direct(&key(&server.url("/a"))).await;
		assert!(result.is_ok(), "{kind:?}");
	}
}

#[tokio::test]
async fn status_codes_map_to_track_reasons() {
	let f = resolver();
	let cases = [
		(404, ResolveErrorCode::NotFound),
		(410, ResolveErrorCode::NotFound),
		(403, ResolveErrorCode::Private),
		(401, ResolveErrorCode::Private),
		(503, ResolveErrorCode::Internal),
	];
	for (status, expected) in cases {
		let server = RangeServer::start(vec![0u8; 100]).await;
		server.fail_status(status, 1);
		let result = f.resolver.resolve_direct(&key(&server.url("/a.mp3"))).await;
		assert_eq!(code_of(result), expected, "status {status}");
	}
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
fn document_types_are_detected() {
	assert!(is_document_type("text/plain"));
	assert!(is_document_type("Application/PDF"));
	assert!(is_document_type("application/xhtml+xml; charset=utf-8"));
	assert!(!is_document_type("audio/ogg"));
	assert!(!is_document_type("application/octet-stream"));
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

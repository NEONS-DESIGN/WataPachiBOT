//! ニコニコ動画の解決 (`NiconicoResolver`) と振り分けの試験。
//!
//! - ワーカーは URL で応答を決める偽物 (`NiconicoWorker`)。ニコニコ動画の曲には、試験の配信の一覧の URL と
//!   `hls_cookie` を返す
//! - 配信は AES-128 で暗号化した断片と鍵 (`/key.bin`。Cookie が無ければ 403) を `HlsServer` (127.0.0.1 の http) で返す
//! - 外部のネットワークは使わない

#[path = "support/hls_server.rs"]
mod hls_server;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use hls_server::{HlsServer, TEST_HOST};
use serde_json::{json, Value};
use tempfile::TempDir;
use watapachi_bot::audio::chunked::UrlRefresher;
use watapachi_bot::config::{
	CacheConfig, DbConfig, DirectConfig, NiconicoConfig, PlaybackConfig, SoundCloudConfig,
};
use watapachi_bot::db::Database;
use watapachi_bot::domain::{
	ChannelId, Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey,
};
use watapachi_bot::gateway::attachments::{AttachmentSource, HistoryAccess};
use watapachi_bot::net::guard::{guarded_client, AddressFilter};
use watapachi_bot::resolver::cached::{CachedResolver, StreamLength};
use watapachi_bot::resolver::direct::DirectResolver;
use watapachi_bot::resolver::niconico::{is_niconico_mylist_url, NiconicoResolver};
use watapachi_bot::resolver::pool::WorkerClient;
use watapachi_bot::resolver::protocol::WorkerRequest;
use watapachi_bot::resolver::routing::RoutingResolver;
use watapachi_bot::resolver::soundcloud::SoundCloudResolver;
use watapachi_bot::resolver::Resolver;

/// 試験のニコニコ動画の曲の識別子。
const NICO_KEY: &str = "https://www.nicovideo.jp/watch/sm1405937";
/// 試験の YouTube の曲の識別子。
const YOUTUBE_KEY: &str = "dQw4w9WgXcQ";
/// 試験のマイリスト (`Query::Playlist` に入る正規形)。
const MYLIST_URL: &str = "https://www.nicovideo.jp/mylist/3291521";
/// 試験の YouTube のプレイリスト。
const YOUTUBE_PLAYLIST: &str = "https://www.youtube.com/playlist?list=PLtest";
/// 試験の形式の名前。
const NICO_FORMAT_ID: &str = "audio-aac-64kbps";
/// 配信が求める Cookie。
const COOKIE: &str = "domand_bid=good";
/// 配信が求める Cookie と違う値 (鍵の道は 403 になる)。
const WRONG_COOKIE: &str = "domand_bid=bad";
/// 取り直しで返す新しい Cookie。
const FRESH_COOKIE: &str = "domand_bid=fresh";
/// 鍵のファイルの名前。
const KEY_FILE: &str = "key.bin";
/// 鍵の道。
const KEY_PATH: &str = "/key.bin";
/// 試験の鍵。
const TEST_KEY: [u8; 16] = *b"0123456789abcdef";
/// 試験の IV (一覧の `IV=0x…` に書く値)。
const TEST_IV: [u8; 16] = [
	0x2C, 0x88, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0x10, 0x32, 0x54, 0x76, 0x98, 0xBA,
];
/// 仮の題名に使う文面。
const LOADING_TITLE_FOR_TEST: &str = "Loading title";
/// 偽の全長 (MP3 の応答に使う)。
const FAKE_LENGTH: u64 = 4321;
/// 一覧の取得を遅らせる時間 (上限時間の試験)。
const SLOW_PLAYLIST: Duration = Duration::from_millis(1_500);
/// 上限時間の試験で、打ち切りまでに許す時間。
const TIMEOUT_SLACK: Duration = Duration::from_secs(3);
/// 閉じたポート (接続に失敗する一覧の URL に使う)。
const CLOSED_PORT_URL: &str = "http://127.0.0.1:9/playlist.m3u8";
/// 鍵の道に返させる失敗の状態コード。
const SERVER_ERROR: u16 = 500;
/// 形の崩れた断片に使う長さ。
const BROKEN_SEGMENT_LEN: usize = 64;
/// 試験で許す断片の数の上限 (配信の断片より少ない値)。
const FEW_SEGMENTS: u32 = 1;

/// 試験の断片の置き場所。
fn fixture_dir() -> PathBuf {
	PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hls")
}

/// 転送をたどらない、ring の暗号プロバイダを入れたクライアント (本番の組み立てと同じ設定)。
fn client() -> reqwest::Client {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap()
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

fn cache_config() -> CacheConfig {
	CacheConfig {
		playlist_ttl_secs: 14_400,
		search_days: 30,
		track_days: 183,
		history_days: 90,
	}
}

/// 試験の配信を許す `[niconico]` の設定。
fn niconico_config() -> NiconicoConfig {
	NiconicoConfig {
		segment_hosts: vec![TEST_HOST.to_owned()],
		..NiconicoConfig::default()
	}
}

fn nico_key() -> TrackKey {
	TrackKey(NICO_KEY.to_owned())
}

/// 解決の失敗のコード。成功やコードの無い失敗なら panic する。
fn code_of<T: std::fmt::Debug>(result: Result<T, ResolveError>) -> ResolveErrorCode {
	match result {
		Err(ResolveError::Worker { code, .. }) => code,
		other => panic!("コード付きの失敗であること: {other:?}"),
	}
}

/// `data` を AES-128-CBC (PKCS#7) で暗号化する。
fn encrypt(data: &[u8]) -> Vec<u8> {
	use cbc::cipher::block_padding::Pkcs7;
	use cbc::cipher::{BlockModeEncrypt, KeyIvInit};
	cbc::Encryptor::<aes::Aes128>::new(&TEST_KEY.into(), &TEST_IV.into())
		.encrypt_padded_vec::<Pkcs7>(data)
}

/// 16 進の文字列にする。
fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// 暗号化した断片を置いた場所を作る。
///
/// - 初期化の断片は暗号化しない。一覧は `EXT-X-MAP` の後に `EXT-X-KEY` を置く
/// - `broken` が Some なら、その番号の断片は形の崩れた平文を暗号化して置く
fn encrypted_dir(broken: Option<usize>) -> TempDir {
	let dir = tempfile::tempdir().unwrap();
	std::fs::copy(fixture_dir().join("init.mp4"), dir.path().join("init.mp4")).unwrap();
	std::fs::write(dir.path().join(KEY_FILE), TEST_KEY).unwrap();
	let original = std::fs::read_to_string(fixture_dir().join("playlist.m3u8")).unwrap();
	let mut playlist = String::new();
	let mut number = 0usize;
	for line in original.lines() {
		playlist.push_str(line);
		playlist.push('\n');
		if line.starts_with("#EXT-X-MAP:") {
			playlist.push_str(&format!(
				"#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_FILE}\",IV=0x{}\n",
				hex(&TEST_IV)
			));
		} else if !line.is_empty() && !line.starts_with('#') {
			let plain = if broken == Some(number) {
				vec![0u8; BROKEN_SEGMENT_LEN]
			} else {
				std::fs::read(fixture_dir().join(line)).unwrap()
			};
			std::fs::write(dir.path().join(line), encrypt(&plain)).unwrap();
			number += 1;
		}
	}
	std::fs::write(dir.path().join("playlist.m3u8"), playlist).unwrap();
	dir
}

/// 解決に返す内容を替えられる偽のワーカー。
///
/// - ニコニコ動画の曲の resolve には、`playlist_url`・`protocol`・`hls_cookie` を持つ成功を返す
/// - YouTube の曲の resolve にも成功を返す (振り分けの確かめ用)。それ以外は `Unavailable`
struct NiconicoWorker {
	playlist_url: Mutex<String>,
	cookie: Mutex<Option<String>>,
	requests: Mutex<Vec<WorkerRequest>>,
}

impl NiconicoWorker {
	fn new(playlist_url: String, cookie: Option<&str>) -> Self {
		Self {
			playlist_url: Mutex::new(playlist_url),
			cookie: Mutex::new(cookie.map(str::to_owned)),
			requests: Mutex::new(Vec::new()),
		}
	}

	/// 返す一覧の URL を替える。
	fn set_url(&self, url: &str) {
		*self.playlist_url.lock().unwrap() = url.to_owned();
	}

	/// 返す Cookie を替える。
	fn set_cookie(&self, cookie: Option<&str>) {
		*self.cookie.lock().unwrap() = cookie.map(str::to_owned);
	}

	fn requests(&self) -> Vec<WorkerRequest> {
		self.requests.lock().unwrap().clone()
	}
}

#[async_trait]
impl WorkerClient for NiconicoWorker {
	async fn submit(
		&self,
		request: WorkerRequest,
		_priority: Priority,
	) -> Result<Value, ResolveError> {
		self.requests.lock().unwrap().push(request.clone());
		match request {
			WorkerRequest::Resolve { url, format_id }
				if url.starts_with("https://www.nicovideo.jp/") =>
			{
				let format_id = format_id.unwrap_or_else(|| NICO_FORMAT_ID.to_owned());
				let mut reply = json!({
					"id": "sm1405937", "title": "Nico Title", "duration": 32,
					"url": self.playlist_url.lock().unwrap().clone(),
					"http_headers": {}, "format_id": format_id, "expires_at": null,
					"filesize": null, "protocol": "m3u8_native", "is_live": false,
					"thumbnail": null,
				});
				if let Some(cookie) = self.cookie.lock().unwrap().clone() {
					reply["hls_cookie"] = json!(cookie);
				}
				Ok(reply)
			}
			WorkerRequest::Resolve { .. } => Ok(json!({
				"id": YOUTUBE_KEY, "title": "Tube", "duration": 10,
				"url": "https://rr1.googlevideo.com/a?expire=4000000000",
				"http_headers": {}, "format_id": "251", "expires_at": 4_000_000_000i64,
				"filesize": 1000, "protocol": "https", "is_live": false,
				"thumbnail": null,
			})),
			_ => Err(ResolveError::Unavailable),
		}
	}
}

/// 固定の長さを返す StreamLength。
struct FixedLength;

#[async_trait]
impl StreamLength for FixedLength {
	async fn length(
		&self,
		_url: &str,
		_headers: &std::collections::BTreeMap<String, String>,
	) -> Result<u64, ResolveError> {
		Ok(FAKE_LENGTH)
	}
}

/// 添付を使わない試験の添付の取り直し役 (呼ばれたら失敗)。
struct NoAttachments;

#[async_trait]
impl AttachmentSource for NoAttachments {
	async fn history_access(&self, _channel: ChannelId) -> HistoryAccess {
		HistoryAccess::Allowed
	}

	async fn fetch(
		&self,
		_parts: &watapachi_bot::domain::AttachmentParts,
	) -> Result<watapachi_bot::domain::AttachmentRef, ResolveError> {
		Err(ResolveError::Unavailable)
	}
}

/// 試験の一式。TempDir は DB ファイルと配信の置き場のために保持する。
struct NiconicoEnv {
	routing: Arc<RoutingResolver>,
	niconico: Arc<NiconicoResolver>,
	server: HlsServer,
	worker: Arc<NiconicoWorker>,
	_db: Database,
	_dirs: (TempDir, TempDir),
}

impl NiconicoEnv {
	async fn new() -> Self {
		Self::with(None, |_| {}).await
	}

	/// 断片 `broken` を壊し、`[niconico]` の設定を変えて作る。
	async fn with(broken: Option<usize>, change: impl FnOnce(&mut NiconicoConfig)) -> Self {
		// 暗号プロバイダを入れてから、他の client を作る
		let http = client();
		let mut config = niconico_config();
		change(&mut config);
		let content = encrypted_dir(broken);
		let server = HlsServer::start_fixture(&content.path().to_string_lossy(), None).await;
		server.require_cookie(KEY_PATH, COOKIE);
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
		let worker = Arc::new(NiconicoWorker::new(
			server.playlist_url().to_string(),
			Some(COOKIE),
		));
		let cached = Arc::new(CachedResolver::new(
			worker.clone(),
			db.handles.clone(),
			Arc::new(FixedLength),
			cache_config(),
			playback(),
			LOADING_TITLE_FOR_TEST.to_owned(),
		));
		let direct = Arc::new(DirectResolver::new(
			guarded_client(
				AddressFilter::production(),
				DirectConfig::default().max_redirects,
			)
			.unwrap(),
			DirectConfig::default(),
			playback(),
			db.handles.clone(),
			Arc::new(NoAttachments),
		));
		let soundcloud = Arc::new(SoundCloudResolver::new(
			Arc::clone(&cached),
			http.clone(),
			SoundCloudConfig::default(),
		));
		let niconico = Arc::new(NiconicoResolver::with_policy(
			Arc::clone(&cached),
			http,
			config,
			server.policy(),
		));
		let routing = Arc::new(RoutingResolver::new(
			cached,
			direct,
			soundcloud,
			Arc::clone(&niconico),
		));
		Self {
			routing,
			niconico,
			server,
			worker,
			_db: db,
			_dirs: (content, dir),
		}
	}

	/// 配信への要求のうち、`Cookie` が `expected` でないものの数。
	fn requests_without_cookie(&self, expected: &str) -> usize {
		self.server
			.requests()
			.iter()
			.filter(|r| r.cookie.as_deref() != Some(expected))
			.count()
	}
}

/// 解決結果が目録を持つことを確かめ、目録を返す。
fn index_of(stream: &ResolvedStream) -> &watapachi_bot::audio::hls::HlsIndex {
	stream.hls.as_deref().expect("目録を持つこと")
}

#[tokio::test]
async fn niconico_resolve_attaches_encrypted_index() {
	let env = NiconicoEnv::new().await;
	let stream = env
		.niconico
		.resolve(&nico_key(), Priority::Interactive)
		.await
		.unwrap();
	let index = index_of(&stream);
	assert!(index.cipher().is_some(), "暗号化の目録であること");
	assert_eq!(index.segments().len(), env.server.segment_count());
	assert_eq!(stream.filesize, index.total_len());
	assert!(stream.filesize > 0);
	assert_eq!(stream.title, "Nico Title");
	// 鍵は 1 回だけ取り、配信への要求にはいつも Cookie を付ける
	assert_eq!(env.server.request_count(KEY_PATH), 1);
	assert!(!env.server.requests().is_empty());
	assert_eq!(env.requests_without_cookie(COOKIE), 0);
	// 解決結果の Debug に Cookie の値は出ない
	assert!(!format!("{stream:?}").contains("good"));
}

#[tokio::test]
async fn niconico_index_failure_falls_back() {
	// 形の崩れた断片は失敗にせず、目録なし (PipeInput で流れる) で返す
	let env = NiconicoEnv::with(Some(3), |_| {}).await;
	let stream = env
		.niconico
		.resolve(&nico_key(), Priority::Interactive)
		.await
		.unwrap();
	assert!(stream.hls.is_none());
	assert_eq!(stream.filesize, 0);
	assert_eq!(stream.protocol, "m3u8_native");
	assert_eq!(stream.hls_cookie.as_ref().map(|c| c.as_str()), Some(COOKIE));
}

#[tokio::test]
async fn niconico_disabled() {
	let env = NiconicoEnv::with(None, |c| c.enabled = false).await;
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::NiconicoDisabled
	);
	assert_eq!(
		code_of(env.niconico.refresh(&nico_key(), None).await),
		ResolveErrorCode::NiconicoDisabled
	);
	assert_eq!(
		code_of(
			env.niconico
				.refresh_url_only(&nico_key(), NICO_FORMAT_ID)
				.await
		),
		ResolveErrorCode::NiconicoDisabled
	);
	assert_eq!(
		code_of(env.niconico.refresh_without_index(&nico_key(), None).await),
		ResolveErrorCode::NiconicoDisabled
	);
	assert_eq!(
		code_of(
			env.routing
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::NiconicoDisabled
	);
	assert!(env.worker.requests().is_empty());
	assert!(env.server.requests().is_empty());
}

/// 無効の設定では、マイリストの一覧もワーカーに渡さずに `NiconicoDisabled` で断ること。
/// YouTube のプレイリストは今までどおりワーカーへ渡すこと。
#[tokio::test]
async fn niconico_disabled_rejects_mylist() {
	let env = NiconicoEnv::with(None, |c| c.enabled = false).await;
	assert_eq!(
		code_of(env.routing.flat_playlist(MYLIST_URL, 50).await),
		ResolveErrorCode::NiconicoDisabled
	);
	assert!(env.worker.requests().is_empty());

	let _ = env.routing.flat_playlist(YOUTUBE_PLAYLIST, 50).await;
	assert_eq!(env.worker.requests().len(), 1, "YouTube は止めない");
}

/// マイリストの URL の判定は、正規形と、問い合わせの分類が受ける正規でない形 (`sp.`・`/user/…`・`nico.ms`) を
/// マイリストとし、動画やそのほかの URL をマイリストとしないこと。
#[test]
fn niconico_mylist_url_detection() {
	for url in [
		MYLIST_URL,
		"https://nicovideo.jp/mylist/3291521",
		"https://sp.nicovideo.jp/mylist/3291521",
		"https://www.nicovideo.jp/user/317063/mylist/3291521",
		"https://nico.ms/mylist/3291521",
	] {
		assert!(is_niconico_mylist_url(url), "{url}");
	}
	for url in [
		NICO_KEY,
		"https://www.nicovideo.jp/mylist/abc",
		"https://www.nicovideo.jp/my/mylist",
		"https://example.com/mylist/3291521",
		YOUTUBE_PLAYLIST,
		"not a url",
	] {
		assert!(!is_niconico_mylist_url(url), "{url}");
	}
}

#[tokio::test]
async fn niconico_hls_error_mapping() {
	// 鍵が 403 (Cookie が違う) なら NotFound。断片には触れない
	let env = NiconicoEnv::new().await;
	env.worker.set_cookie(Some(WRONG_COOKIE));
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::NotFound
	);
	assert_eq!(env.server.request_count(KEY_PATH), 1);

	// 鍵が 500 なら Internal
	let env = NiconicoEnv::new().await;
	env.server.fail_path(KEY_PATH, SERVER_ERROR);
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::Internal
	);
	assert_eq!(env.server.request_count(KEY_PATH), 1);

	// 一覧に届かない (送受信の失敗) なら Internal
	let env = NiconicoEnv::new().await;
	env.worker.set_url(CLOSED_PORT_URL);
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::Internal
	);

	// 断片が多すぎれば TooLong
	let env = NiconicoEnv::with(None, |c| c.max_segments = FEW_SEGMENTS).await;
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::TooLong
	);

	// 上限時間を過ぎれば Timeout
	let env = NiconicoEnv::with(None, |c| c.index_timeout_secs = 1).await;
	env.server.set_playlist_delay(SLOW_PLAYLIST);
	let started = std::time::Instant::now();
	let result = env
		.niconico
		.resolve(&nico_key(), Priority::Interactive)
		.await;
	assert!(matches!(result, Err(ResolveError::Timeout)), "{result:?}");
	assert!(started.elapsed() < TIMEOUT_SLACK);
}

#[tokio::test]
async fn niconico_without_cookie_is_internal_and_sends_nothing() {
	let env = NiconicoEnv::new().await;
	env.worker.set_cookie(None);
	assert_eq!(
		code_of(
			env.niconico
				.resolve(&nico_key(), Priority::Interactive)
				.await
		),
		ResolveErrorCode::Internal
	);
	assert!(env.server.requests().is_empty());
}

#[tokio::test]
async fn niconico_url_only_refresh_returns_fresh_cookie_without_index() {
	let env = NiconicoEnv::new().await;
	env.worker.set_cookie(Some(FRESH_COOKIE));
	let fresh = env
		.niconico
		.refresh_url_only(&nico_key(), NICO_FORMAT_ID)
		.await
		.unwrap();
	assert!(fresh.hls.is_none());
	assert_eq!(
		fresh.hls_cookie.as_ref().map(|c| c.as_str()),
		Some(FRESH_COOKIE)
	);
	assert!(matches!(
		env.worker.requests().as_slice(),
		[WorkerRequest::Resolve { format_id: Some(id), .. }] if id == NICO_FORMAT_ID
	));
	// 目録を作らないため、配信には触れない
	assert!(env.server.requests().is_empty());
	let without = env
		.niconico
		.refresh_without_index(&nico_key(), Some(NICO_FORMAT_ID))
		.await
		.unwrap();
	assert!(without.hls.is_none());
	assert!(env.server.requests().is_empty());
}

#[tokio::test]
async fn routing_niconico() {
	let env = NiconicoEnv::new().await;

	// resolve と refresh は目録付き。ワーカーへは毎回送り、鍵は解決のたびに 1 回
	let resolved = env
		.routing
		.resolve(&nico_key(), Priority::Interactive)
		.await
		.unwrap();
	assert!(index_of(&resolved).cipher().is_some());
	assert_eq!(env.server.request_count(KEY_PATH), 1);
	let refreshed = Resolver::refresh(env.routing.as_ref(), &nico_key(), Some(NICO_FORMAT_ID))
		.await
		.unwrap();
	assert!(index_of(&refreshed).cipher().is_some());
	assert_eq!(env.server.request_count(KEY_PATH), 2);

	// 目録を作らない 2 つの道は配信に触れない
	let before = env.server.requests().len();
	let no_index = env
		.routing
		.refresh_without_index(&nico_key(), Some(NICO_FORMAT_ID))
		.await
		.unwrap();
	assert!(no_index.hls.is_none());
	let url_only = UrlRefresher::refresh(env.routing.as_ref(), &nico_key(), NICO_FORMAT_ID)
		.await
		.unwrap();
	assert!(url_only.hls.is_none());
	assert_eq!(
		url_only.hls_cookie.as_ref().map(|c| c.as_str()),
		Some(COOKIE)
	);
	assert_eq!(env.server.requests().len(), before);
	assert_eq!(env.worker.requests().len(), 4);

	// YouTube は今までどおりワーカーへ送るだけで、配信には触れない
	let youtube = env
		.routing
		.resolve(&TrackKey(YOUTUBE_KEY.to_owned()), Priority::Interactive)
		.await
		.unwrap();
	assert!(youtube.hls.is_none());
	assert_eq!(env.server.requests().len(), before);
}

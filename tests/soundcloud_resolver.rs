//! SoundCloud の解決 (`SoundCloudResolver`) と短縮リンクの展開 (`ShortLinkExpander`) の試験。
//!
//! - ワーカーは URL で応答を決める偽物 (`SoundCloudWorker`)。SoundCloud の曲には、試験の HLS の配信の一覧の URL を返す
//! - 一覧と断片は `HlsServer` (127.0.0.1 の http) から取るため、許可の判定は http を許す試験の設定にする
//! - 短縮リンクの要求先も 127.0.0.1 の試験の配信に向ける (試験の組み立てだけ。本番は `on.soundcloud.com` の https に固定)
//! - 外部のネットワークは使わない

#[path = "support/hls_server.rs"]
mod hls_server;

use std::path::PathBuf;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::Response;
use axum::Router;
use hls_server::{HlsServer, TEST_FORMAT_ID, TEST_HOST, TEST_TRACK};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use url::Url;
use watapachi_bot::audio::chunked::UrlRefresher;
use watapachi_bot::audio::hls::{build_index, HostPolicy};
use watapachi_bot::config::{
	CacheConfig, DbConfig, DirectConfig, HlsSourceConfig, NiconicoConfig, PlaybackConfig,
	SoundCloudConfig,
};
use watapachi_bot::db::Database;
use watapachi_bot::domain::{
	Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey, TrackKind,
};
use watapachi_bot::gateway::attachments::{AttachmentSource, HistoryAccess};
use watapachi_bot::guild::query::Query;
use watapachi_bot::net::guard::{guarded_client, AddressFilter};
use watapachi_bot::resolver::cached::{CachedResolver, StreamLength};
use watapachi_bot::resolver::direct::DirectResolver;
use watapachi_bot::resolver::niconico::NiconicoResolver;
use watapachi_bot::resolver::pool::WorkerClient;
use watapachi_bot::resolver::protocol::WorkerRequest;
use watapachi_bot::resolver::routing::RoutingResolver;
use watapachi_bot::resolver::soundcloud::{ShortLinkExpander, SoundCloudResolver};
use watapachi_bot::resolver::Resolver;

/// SoundCloud の仮の題名に使う文面。
const LOADING_TITLE_FOR_TEST: &str = "Loading title";
/// 試験の SoundCloud のプレイリストの URL。
const TEST_SET: &str = "https://soundcloud.com/artist/sets/album";
/// 試験の YouTube のプレイリストの URL。
const TEST_YOUTUBE_LIST: &str = "https://www.youtube.com/playlist?list=PL0123456789";
/// 偽の全長 (MP3 の応答に使う)。
const FAKE_LENGTH: u64 = 4321;
/// 断片の URL の期限 (遠い先)。
const SEGMENT_EXPIRES: i64 = 4_000_000_000;
/// DB の行を待つ上限。
const WAIT_LIMIT: Duration = Duration::from_secs(5);
/// DB の行を確かめる間隔。
const WAIT_POLL: Duration = Duration::from_millis(5);
/// 短縮リンクの要求の上限 (試験)。
const SHORT_LINK_TIMEOUT: Duration = Duration::from_secs(2);

/// 試験の断片の置き場所 (`HlsServer::start_fixture` に渡す形)。
fn fixture_path() -> String {
	PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join("tests/fixtures/hls")
		.to_string_lossy()
		.into_owned()
}

/// ring の暗号プロバイダを入れる。クライアントを作る前に呼ぶ。
///
/// - 試験ごとに別のプロセスで走らせる実行 (nextest) でも、最初のクライアントの前に入るようにする
/// - 呼び方: `install_crypto_provider();`
fn install_crypto_provider() {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
}

/// 転送をたどらない、ring の暗号プロバイダを入れたクライアント (本番の組み立てと同じ設定)。
fn client() -> reqwest::Client {
	install_crypto_provider();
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

/// 試験の配信を許す `[soundcloud]` の設定。
fn soundcloud_config() -> SoundCloudConfig {
	SoundCloudConfig {
		segment_hosts: vec![TEST_HOST.to_owned()],
		..SoundCloudConfig::default()
	}
}

fn sc_key() -> TrackKey {
	TrackKey(TEST_TRACK.to_owned())
}

/// 解決の失敗のコード。成功やコードの無い失敗なら panic する。
fn code_of<T: std::fmt::Debug>(result: Result<T, ResolveError>) -> ResolveErrorCode {
	match result {
		Err(ResolveError::Worker { code, .. }) => code,
		other => panic!("コード付きの失敗であること: {other:?}"),
	}
}

/// URL で応答を決める偽のワーカー。
///
/// - SoundCloud の曲の resolve には、`playlist_url` と `protocol` を持つ成功を返す (HLS は filesize と expires_at が None)
/// - プレイリストには空の一覧を返す。それ以外は `Unavailable`
struct SoundCloudWorker {
	playlist_url: Mutex<String>,
	protocol: Mutex<String>,
	requests: Mutex<Vec<WorkerRequest>>,
}

impl SoundCloudWorker {
	fn new(playlist_url: String) -> Self {
		Self {
			playlist_url: Mutex::new(playlist_url),
			protocol: Mutex::new("m3u8_native".to_owned()),
			requests: Mutex::new(Vec::new()),
		}
	}

	/// 返す一覧の URL を替える。
	fn set_url(&self, url: &str) {
		*self.playlist_url.lock().unwrap() = url.to_owned();
	}

	/// 返すプロトコルを替える。
	fn set_protocol(&self, protocol: &str) {
		*self.protocol.lock().unwrap() = protocol.to_owned();
	}

	fn requests(&self) -> Vec<WorkerRequest> {
		self.requests.lock().unwrap().clone()
	}
}

#[async_trait]
impl WorkerClient for SoundCloudWorker {
	async fn submit(
		&self,
		request: WorkerRequest,
		_priority: Priority,
	) -> Result<Value, ResolveError> {
		self.requests.lock().unwrap().push(request.clone());
		match request {
			WorkerRequest::Resolve { url, format_id }
				if url.starts_with("https://soundcloud.com/") =>
			{
				let protocol = self.protocol.lock().unwrap().clone();
				let format_id = format_id.unwrap_or_else(|| TEST_FORMAT_ID.to_owned());
				Ok(json!({
					"id": "123", "title": "Real Title", "duration": 32,
					"url": self.playlist_url.lock().unwrap().clone(),
					"http_headers": {}, "format_id": format_id, "expires_at": null,
					"filesize": null, "protocol": protocol, "is_live": false,
					"thumbnail": "https://i1.sndcdn.com/a.jpg",
					"webpage_url": TEST_TRACK,
				}))
			}
			WorkerRequest::FlatPlaylist { .. } => Ok(json!({"title": "list", "entries": []})),
			_ => Err(ResolveError::Unavailable),
		}
	}
}

/// 固定の長さを返す StreamLength (MP3 の応答の全長の補完)。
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
	async fn history_access(&self, _channel: watapachi_bot::domain::ChannelId) -> HistoryAccess {
		HistoryAccess::Allowed
	}

	async fn fetch(
		&self,
		_parts: &watapachi_bot::domain::AttachmentParts,
	) -> Result<watapachi_bot::domain::AttachmentRef, ResolveError> {
		Err(ResolveError::Unavailable)
	}
}

/// 短縮リンクの試験の配信。決めた状態コードと `Location` を返し、要求を数える。
struct ShortLinkServer {
	addr: std::net::SocketAddr,
	shared: Arc<ShortShared>,
	task: JoinHandle<()>,
}

/// 短縮リンクの配信の共有状態。
struct ShortShared {
	reply: Mutex<(StatusCode, Option<String>)>,
	delay: Mutex<Duration>,
	paths: Mutex<Vec<String>>,
}

/// 短縮リンクの配信の応答。
async fn short_handle(State(shared): State<Arc<ShortShared>>, uri: axum::http::Uri) -> Response {
	shared.paths.lock().unwrap().push(uri.path().to_owned());
	let delay = *shared.delay.lock().unwrap();
	if !delay.is_zero() {
		tokio::time::sleep(delay).await;
	}
	let (status, location) = shared.reply.lock().unwrap().clone();
	let mut builder = Response::builder().status(status);
	if let Some(location) = location {
		builder = builder.header(header::LOCATION, location);
	}
	builder.body(Body::empty()).unwrap()
}

impl ShortLinkServer {
	async fn start() -> Self {
		let shared = Arc::new(ShortShared {
			reply: Mutex::new((StatusCode::NOT_FOUND, None)),
			delay: Mutex::new(Duration::ZERO),
			paths: Mutex::new(Vec::new()),
		});
		let app = Router::new()
			.fallback(short_handle)
			.with_state(Arc::clone(&shared));
		let listener = tokio::net::TcpListener::bind((TEST_HOST, 0)).await.unwrap();
		let addr = listener.local_addr().unwrap();
		let task = tokio::spawn(async move {
			let _ = axum::serve(listener, app).await;
		});
		Self { addr, shared, task }
	}

	/// 次からの応答を決める。
	fn reply(&self, status: StatusCode, location: Option<&str>) {
		*self.shared.reply.lock().unwrap() = (status, location.map(str::to_owned));
	}

	fn set_delay(&self, delay: Duration) {
		*self.shared.delay.lock().unwrap() = delay;
	}

	/// 受けた要求のパス。
	fn paths(&self) -> Vec<String> {
		self.shared.paths.lock().unwrap().clone()
	}

	/// 短縮リンクの URL (試験の配信)。
	fn link(&self, code: &str) -> Url {
		Url::parse(&format!("http://{}/{code}", self.addr)).unwrap()
	}

	/// この配信を許す判定。
	fn policy(&self) -> HostPolicy {
		HostPolicy::new(vec![TEST_HOST.to_owned()], false)
	}

	/// この配信へ向けた展開役。
	fn expander(&self, timeout: Duration) -> ShortLinkExpander {
		ShortLinkExpander::with_policy(client(), timeout, self.policy())
	}
}

impl Drop for ShortLinkServer {
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// 試験の一式。TempDir は DB ファイルのために保持する。
struct SoundCloudEnv {
	routing: Arc<RoutingResolver>,
	server: HlsServer,
	short: ShortLinkServer,
	worker: Arc<SoundCloudWorker>,
	db: Database,
	_dir: TempDir,
}

impl SoundCloudEnv {
	async fn new() -> Self {
		Self::with(|_| {}).await
	}

	/// `[soundcloud]` の設定を変えて作る。
	async fn with(change: impl FnOnce(&mut SoundCloudConfig)) -> Self {
		// 下の guarded_client は client() より先にクライアントを作る
		install_crypto_provider();
		let mut config = soundcloud_config();
		change(&mut config);
		let server = HlsServer::start_fixture(&fixture_path(), Some(SEGMENT_EXPIRES)).await;
		let short = ShortLinkServer::start().await;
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
		let worker = Arc::new(SoundCloudWorker::new(server.playlist_url().to_string()));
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
		let soundcloud = Arc::new(SoundCloudResolver::with_parts(
			Arc::clone(&cached),
			client(),
			config,
			server.policy(),
			short.expander(SHORT_LINK_TIMEOUT),
		));
		let niconico = Arc::new(NiconicoResolver::new(
			Arc::clone(&cached),
			client(),
			NiconicoConfig::default(),
		));
		let routing = Arc::new(RoutingResolver::new(cached, direct, soundcloud, niconico));
		Self {
			routing,
			server,
			short,
			worker,
			db,
			_dir: dir,
		}
	}

	/// ワーカーへ送った要求の数。
	fn worker_calls(&self) -> usize {
		self.worker.requests().len()
	}

	/// 一覧以外 (初期化の断片と断片) への要求の数。
	fn header_fetches(&self) -> usize {
		self.server
			.requests()
			.iter()
			.filter(|r| r.path != "/playlist.m3u8")
			.count()
	}

	/// 表の行数。
	async fn rows(&self, table: &'static str) -> i64 {
		self.db
			.handles
			.reader
			.read(move |c| {
				Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
			})
			.await
			.unwrap()
	}

	/// 切り離した書き込みで、表の行数が `n` になるまで待つ。
	async fn wait_rows(&self, table: &'static str, n: i64) {
		tokio::time::timeout(WAIT_LIMIT, async {
			while self.rows(table).await != n {
				tokio::time::sleep(WAIT_POLL).await;
			}
		})
		.await
		.unwrap_or_else(|_| panic!("{table} の行数が {n} になること"));
	}

	/// 配信の一覧から、試験の側で目録を作ったときの全長。
	async fn expected_total_len(&self) -> u64 {
		build_index(
			&client(),
			self.server.playlist(),
			&HlsSourceConfig::from(&soundcloud_config()),
			None,
			None,
		)
		.await
		.unwrap()
		.total_len()
	}
}

/// 解決結果が目録を持つことを確かめ、目録を返す。
fn index_of(stream: &ResolvedStream) -> &watapachi_bot::audio::hls::HlsIndex {
	stream.hls.as_deref().expect("目録を持つこと")
}

#[tokio::test]
async fn soundcloud_hls_resolve_attaches_index_and_skips_resolve_cache() {
	let env = SoundCloudEnv::new().await;
	let stream = env
		.routing
		.resolve(&sc_key(), Priority::Interactive)
		.await
		.unwrap();
	let index = index_of(&stream);
	assert_eq!(index.segments().len(), env.server.segment_count());
	assert_eq!(stream.filesize, env.expected_total_len().await);
	assert_eq!(stream.filesize, index.total_len());
	assert_eq!(stream.title, "Real Title");
	env.wait_rows("track_meta", 1).await;
	assert_eq!(env.rows("resolve_cache").await, 0);

	// 2 回目もキャッシュを使わずにワーカーへ送り、目録を作り直す
	let again = env
		.routing
		.resolve(&sc_key(), Priority::Prefetch)
		.await
		.unwrap();
	assert!(again.hls.is_some());
	assert_eq!(env.worker_calls(), 2);
	assert_eq!(env.rows("resolve_cache").await, 0);
	assert_eq!(env.rows("track_meta").await, 1);
}

#[tokio::test]
async fn resolver_refresh_for_soundcloud_rebuilds_index() {
	let env = SoundCloudEnv::new().await;
	let fresh = Resolver::refresh(env.routing.as_ref(), &sc_key(), Some(TEST_FORMAT_ID))
		.await
		.unwrap();
	assert!(fresh.hls.is_some());
	assert!(matches!(
		env.worker.requests().as_slice(),
		[WorkerRequest::Resolve { format_id: Some(id), .. }] if id == TEST_FORMAT_ID
	));
	env.wait_rows("track_meta", 1).await;
	assert_eq!(env.rows("resolve_cache").await, 0);
}

#[tokio::test]
async fn url_refresh_for_soundcloud_has_no_index() {
	let env = SoundCloudEnv::new().await;
	let fresh = UrlRefresher::refresh(env.routing.as_ref(), &sc_key(), TEST_FORMAT_ID)
		.await
		.unwrap();
	assert!(fresh.hls.is_none());
	assert_eq!(fresh.url, env.server.playlist_url().as_str());
	assert_eq!(env.header_fetches(), 0);
	assert_eq!(env.server.playlist_fetches(), 0);
	assert!(matches!(
		env.worker.requests().as_slice(),
		[WorkerRequest::Resolve { format_id: Some(id), .. }] if id == TEST_FORMAT_ID
	));
}

#[tokio::test]
async fn refresh_without_index_for_soundcloud_fetches_no_segments() {
	// PipeInput の段の取り直しは目録を作らない (一覧も断片も取らない)
	let env = SoundCloudEnv::new().await;
	let fresh = env
		.routing
		.refresh_without_index(&sc_key(), Some(TEST_FORMAT_ID))
		.await
		.unwrap();
	assert!(fresh.hls.is_none());
	assert_eq!(fresh.protocol, "m3u8_native");
	assert_eq!(env.header_fetches(), 0);
	assert_eq!(env.server.playlist_fetches(), 0);
	assert!(matches!(
		env.worker.requests().as_slice(),
		[WorkerRequest::Resolve { format_id: Some(id), .. }] if id == TEST_FORMAT_ID
	));
	env.wait_rows("track_meta", 1).await;
	assert_eq!(env.rows("resolve_cache").await, 0);
}

#[tokio::test]
async fn refresh_without_index_is_rejected_when_disabled() {
	let env = SoundCloudEnv::with(|config| config.enabled = false).await;
	assert_eq!(
		code_of(
			env.routing
				.refresh_without_index(&sc_key(), Some(TEST_FORMAT_ID))
				.await
		),
		ResolveErrorCode::SoundCloudDisabled
	);
	assert_eq!(env.worker_calls(), 0);
}

#[tokio::test]
async fn disabled_soundcloud_is_rejected_without_worker() {
	let env = SoundCloudEnv::with(|c| c.enabled = false).await;
	assert_eq!(
		code_of(env.routing.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::SoundCloudDisabled
	);
	assert_eq!(
		code_of(Resolver::refresh(env.routing.as_ref(), &sc_key(), None).await),
		ResolveErrorCode::SoundCloudDisabled
	);
	assert_eq!(
		code_of(UrlRefresher::refresh(env.routing.as_ref(), &sc_key(), TEST_FORMAT_ID).await),
		ResolveErrorCode::SoundCloudDisabled
	);
	assert_eq!(
		code_of(env.routing.flat_playlist(TEST_SET, 50).await),
		ResolveErrorCode::SoundCloudDisabled
	);
	env.short.reply(StatusCode::FOUND, Some(TEST_TRACK));
	assert_eq!(
		code_of(
			env.routing
				.expand_short_link(&env.short.link("AbCd1"))
				.await
		),
		ResolveErrorCode::SoundCloudDisabled
	);
	assert_eq!(env.worker_calls(), 0);
	assert!(env.short.paths().is_empty());
	assert!(env.server.requests().is_empty());

	// YouTube のプレイリストは無効の設定に関係なくワーカーへ渡す
	env.routing
		.flat_playlist(TEST_YOUTUBE_LIST, 50)
		.await
		.unwrap();
	assert_eq!(env.worker_calls(), 1);
}

#[tokio::test]
async fn enabled_soundcloud_playlist_goes_to_worker() {
	let env = SoundCloudEnv::new().await;
	env.routing.flat_playlist(TEST_SET, 50).await.unwrap();
	assert!(matches!(
		env.worker.requests().as_slice(),
		[WorkerRequest::FlatPlaylist { url, .. }] if url == TEST_SET
	));
}

#[tokio::test]
async fn encrypted_playlist_is_drm() {
	let env = SoundCloudEnv::new().await;
	let text = String::from_utf8(env.server.file("/playlist.m3u8").to_vec()).unwrap();
	let encrypted = text.replacen(
		"#EXT-X-MAP:",
		"#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\"\n#EXT-X-MAP:",
		1,
	);
	env.server
		.replace_file("/playlist.m3u8", encrypted.into_bytes());
	assert_eq!(
		code_of(env.routing.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::Drm
	);
	assert_eq!(env.header_fetches(), 0);
}

#[tokio::test]
async fn playlist_without_map_resolves_without_index() {
	// 初期化の断片の無い一覧 (Opus の HLS など) は失敗にせず、目録なし (PipeInput で流れる) で返す
	let env = SoundCloudEnv::new().await;
	let text = String::from_utf8(env.server.file("/playlist.m3u8").to_vec()).unwrap();
	let without_map: String = text
		.lines()
		.filter(|line| !line.starts_with("#EXT-X-MAP:"))
		.map(|line| {
			format!(
				"{line}
"
			)
		})
		.collect();
	assert_ne!(without_map, text);
	env.server
		.replace_file("/playlist.m3u8", without_map.into_bytes());
	let stream = env
		.routing
		.resolve(&sc_key(), Priority::Interactive)
		.await
		.unwrap();
	assert!(stream.hls.is_none());
	assert_eq!(stream.filesize, 0);
	assert_eq!(stream.protocol, "m3u8_native");
	assert_eq!(env.header_fetches(), 0);
}

#[tokio::test]
async fn too_many_segments_is_too_long() {
	let env = SoundCloudEnv::with(|c| c.max_segments = 1).await;
	assert_eq!(
		code_of(env.routing.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::TooLong
	);
	assert_eq!(env.header_fetches(), 0);
}

#[tokio::test]
async fn playlist_outside_allowed_hosts_is_unsupported_without_request() {
	let env = SoundCloudEnv::new().await;
	let foreign = format!(
		"http://localhost:{}/playlist.m3u8",
		env.server.playlist_url().port().unwrap()
	);
	env.worker.set_url(&foreign);
	assert_eq!(
		code_of(env.routing.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::UnsupportedUrl
	);
	assert!(env.server.requests().is_empty());
}

#[tokio::test]
async fn production_policy_refuses_http_playlist() {
	// 本番の組み立て (`SoundCloudResolver::new`) は https だけを許す
	let env = SoundCloudEnv::new().await;
	let cached = Arc::new(CachedResolver::new(
		env.worker.clone(),
		env.db.handles.clone(),
		Arc::new(FixedLength),
		cache_config(),
		playback(),
		LOADING_TITLE_FOR_TEST.to_owned(),
	));
	let production = SoundCloudResolver::new(cached, client(), soundcloud_config());
	assert_eq!(
		code_of(production.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::UnsupportedUrl
	);
	assert!(env.server.requests().is_empty());
}

#[tokio::test]
async fn unexpected_fragment_shape_resolves_without_index() {
	// 形の崩れた断片は失敗にせず、目録なし (PipeInput で流れる) で返す
	let env = SoundCloudEnv::new().await;
	let path = env.server.segment_path(3).to_owned();
	env.server.replace_file(&path, vec![0u8; 64]);
	let stream = env
		.routing
		.resolve(&sc_key(), Priority::Interactive)
		.await
		.unwrap();
	assert!(stream.hls.is_none());
	assert_eq!(stream.filesize, 0);
	assert_eq!(stream.protocol, "m3u8_native");
}

#[tokio::test]
async fn segment_redirect_is_unsupported() {
	let env = SoundCloudEnv::new().await;
	env.server
		.redirect_segment(2, "http://127.0.0.1:9/elsewhere");
	// 断片の転送はたどらずに断る
	assert_eq!(
		code_of(env.routing.resolve(&sc_key(), Priority::Interactive).await),
		ResolveErrorCode::UnsupportedUrl
	);
	assert!(env.server.requests().iter().all(|r| r.path != "/elsewhere"));
}

#[tokio::test]
async fn slow_index_times_out() {
	let env = SoundCloudEnv::with(|c| c.index_timeout_secs = 1).await;
	env.server.set_delay(Duration::from_millis(1_500));
	let started = std::time::Instant::now();
	let result = env.routing.resolve(&sc_key(), Priority::Interactive).await;
	assert!(matches!(result, Err(ResolveError::Timeout)), "{result:?}");
	assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn progressive_mp3_has_no_index_and_skips_resolve_cache() {
	let env = SoundCloudEnv::new().await;
	env.worker.set_protocol("https");
	env.worker.set_url("https://cf-media.sndcdn.com/a.mp3");
	let stream = env
		.routing
		.resolve(&sc_key(), Priority::Interactive)
		.await
		.unwrap();
	assert!(stream.hls.is_none());
	assert_eq!(stream.filesize, FAKE_LENGTH);
	assert!(env.server.requests().is_empty());
	env.wait_rows("track_meta", 1).await;
	assert_eq!(env.rows("resolve_cache").await, 0);
}

#[tokio::test]
async fn short_link_expands_once_and_validates_target() {
	let env = SoundCloudEnv::new().await;
	let link = env.short.link("AbCd1");

	// 曲: 問い合わせ (ref・utm) を外して正規化する
	env.short.reply(
		StatusCode::FOUND,
		Some(
			"https://soundcloud.com/artist/track?ref=clipboard&p=i&c=1&si=abc&utm_source=clipboard",
		),
	);
	assert_eq!(
		env.routing.expand_short_link(&link).await.unwrap(),
		Query::Track(TrackKey(TEST_TRACK.to_owned()))
	);

	// プレイリスト
	env.short.reply(
		StatusCode::MOVED_PERMANENTLY,
		Some("https://m.soundcloud.com/artist/sets/album?si=abc"),
	);
	assert_eq!(
		env.routing.expand_short_link(&link).await.unwrap(),
		Query::Playlist(TEST_SET.to_owned())
	);

	// 他のサイト・投稿者のページ・別の短縮リンク・直リンクの形は断る
	for location in [
		"https://www.youtube.com/watch?v=abcdefghijk",
		"https://soundcloud.com/artist",
		"https://soundcloud.com/artist/likes",
		"https://on.soundcloud.com/Other1",
		"https://example.com/a.mp3",
		"/artist/track",
	] {
		env.short.reply(StatusCode::FOUND, Some(location));
		assert_eq!(
			code_of(env.routing.expand_short_link(&link).await),
			ResolveErrorCode::UnsupportedUrl,
			"{location}"
		);
	}

	// 転送の先が同じ配信でも、2 回目の要求を送らない
	let before = env.short.paths().len();
	let next = format!("http://{}/followed", env.short.addr);
	env.short.reply(StatusCode::FOUND, Some(&next));
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::UnsupportedUrl
	);
	assert_eq!(env.short.paths().len(), before + 1);
	assert!(env.short.paths().iter().all(|p| p != "/followed"));

	// 転送でない応答・Location の無い転送
	env.short.reply(StatusCode::NOT_FOUND, None);
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::NotFound
	);
	env.short.reply(StatusCode::OK, None);
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::UnsupportedUrl
	);
	env.short.reply(StatusCode::FOUND, None);
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::UnsupportedUrl
	);
	env.short.reply(StatusCode::SERVICE_UNAVAILABLE, None);
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::Internal
	);
	// 429 は YouTube の利用制限と分ける (文面が YouTube のログインを案内しないように)
	env.short.reply(StatusCode::TOO_MANY_REQUESTS, None);
	assert_eq!(
		code_of(env.routing.expand_short_link(&link).await),
		ResolveErrorCode::SoundCloudRateLimited
	);

	// 短縮リンクではワーカーにも HLS の配信にも触れない
	assert_eq!(env.worker_calls(), 0);
	assert!(env.server.requests().is_empty());
}

#[tokio::test]
async fn short_link_times_out() {
	let short = ShortLinkServer::start().await;
	short.reply(StatusCode::FOUND, Some(TEST_TRACK));
	short.set_delay(Duration::from_secs(2));
	let expander = short.expander(Duration::from_millis(200));
	let started = std::time::Instant::now();
	let result = expander.expand(&short.link("AbCd1")).await;
	assert!(matches!(result, Err(ResolveError::Timeout)), "{result:?}");
	assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn production_short_link_expander_only_targets_on_soundcloud_https() {
	let short = ShortLinkServer::start().await;
	short.reply(StatusCode::FOUND, Some(TEST_TRACK));
	let expander = ShortLinkExpander::new(client(), SHORT_LINK_TIMEOUT);
	for url in [
		short.link("AbCd1").to_string(),
		"http://on.soundcloud.com/AbCd1".to_owned(),
		"https://evil.example/AbCd1".to_owned(),
		"https://on.soundcloud.com:8443/AbCd1".to_owned(),
	] {
		assert_eq!(
			code_of(expander.expand(&Url::parse(&url).unwrap()).await),
			ResolveErrorCode::UnsupportedUrl,
			"{url}"
		);
	}
	assert!(short.paths().is_empty());
}

#[tokio::test]
async fn expanded_track_kind_is_soundcloud() {
	// 展開の結果の曲はそのまま SoundCloud の解決へ回せる
	let env = SoundCloudEnv::new().await;
	env.short.reply(
		StatusCode::FOUND,
		Some("https://soundcloud.com/artist/track/s-AbC12?si=x"),
	);
	let Query::Track(key) = env
		.routing
		.expand_short_link(&env.short.link("AbCd1"))
		.await
		.unwrap()
	else {
		panic!("曲であること");
	};
	assert_eq!(key.kind(), TrackKind::SoundCloud);
}

//! `HlsRequest` の試験の補助。
//!
//! - 目録は試験の配信 (`HlsServer`) から `build_index` で作る (手で組まない)
//! - symphonia で開く口は 2 つ。`open_with_symphonia` は読み手が求めた分だけ読む包み (先読みのバイト数を数える試験に使う)、
//!   `open_through_adapter` は本番と同じ `Compose::create_async` の包み (`AsyncAdapterStream` + 見張り)
//! - symphonia の呼び出しは同期で読むため、`tokio::task::block_in_place` の中 (多重スレッドの実行器) で呼ぶ
//!
//! 呼び出し方:
//! ```ignore
//! let (server, index) = fixture_index().await;
//! let bytes = read_all(request(&server, &index).into_stream()).await;
//! assert_eq!(bytes, expected_virtual_bytes(&server, &index));
//! ```

#![allow(dead_code)]

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use songbird::input::Compose;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, TrackType};
use symphonia::core::io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::packet::Packet;
use symphonia::core::units::Timestamp;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::runtime::Handle;
use watapachi_bot::audio::chunked::{
	ChunkConfig, ChunkError, UrlRefresher, EXPIRY_RECHECK_INTERVAL,
};
use watapachi_bot::audio::hls::{
	build_index, HlsIndex, HlsRefreshConfig, HlsRequest, HlsStream, IndexedSegment,
};
use watapachi_bot::config::{HlsSourceConfig, SoundCloudConfig};
use watapachi_bot::domain::{ResolveError, ResolvedStream, TrackKey};

use crate::hls_server::{soundcloud_stream, HlsServer, TEST_HOST, TEST_MAX_SEGMENTS};

/// 先読みの 1 回の取得量。試験の断片 (中身が約 16KiB) を数回に分けて取る大きさ
pub const CHUNK_SIZE: u64 = 8192;
/// 読み手が待つ取得の 1 回の取得量
pub const INITIAL_CHUNK_SIZE: u64 = 4096;
/// 狙いの断片の中身に加えて読んでよい量 (次の断片への先読み 1 回分)
pub const CHUNK_SLACK: u64 = CHUNK_SIZE;
/// 期限の余裕 (`refresh_margin`)
pub const REFRESH_MARGIN: Duration = Duration::from_secs(300);
/// 期限に余裕のある目録の、今からの期限
pub const FAR_EXPIRY: Duration = Duration::from_secs(7200);
/// `read_some` で読む量 (試験の見出しは数 KiB のため、中身まで届き、先読みも起きる)
const READ_SOME_BYTES: usize = 32 * 1024;
/// `wait_for_quiet` の確かめの間隔
const QUIET_POLL: Duration = Duration::from_millis(20);
/// `wait_for_quiet` で落ち着いたとみなす、続けて変わらなかった回数
const QUIET_ROUNDS: usize = 5;
/// `wait_for_quiet` の確かめの回数の上限 (約 3 秒)
const QUIET_MAX_ROUNDS: usize = 150;

/// 今の UNIX 秒。
pub fn now() -> i64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap()
		.as_secs() as i64
}

/// 転送をたどらない、ring の暗号プロバイダを入れたクライアント。
pub fn client() -> reqwest::Client {
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap()
}

/// 試験のチャンク取得の設定。
pub fn chunk_config() -> ChunkConfig {
	ChunkConfig {
		chunk_size: CHUNK_SIZE,
		initial_chunk_size: INITIAL_CHUNK_SIZE,
		fetch_timeout: Duration::from_secs(5),
		refresh_timeout: Duration::from_secs(5),
		attempts: 3,
		refresh_margin: REFRESH_MARGIN,
		available_wait_max: Duration::ZERO,
		expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
	}
}

/// 試験の配信を許す取り直しの設定。
pub fn hls_config(server: &HlsServer) -> HlsRefreshConfig {
	HlsRefreshConfig {
		policy: server.policy(),
		max_segments: TEST_MAX_SEGMENTS,
		playlist_timeout: Duration::from_secs(5),
	}
}

/// 試験の配信を許す目録の設定。
fn index_config() -> HlsSourceConfig {
	HlsSourceConfig::from(&SoundCloudConfig {
		segment_hosts: vec![TEST_HOST.to_owned()],
		..SoundCloudConfig::default()
	})
}

/// 試験の断片の置き場所。
fn fixture_path() -> String {
	std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join("tests/fixtures/hls")
		.to_string_lossy()
		.into_owned()
}

/// 試験の配信を立て、期限に余裕のある目録を作る。
pub async fn fixture_index() -> (HlsServer, Arc<HlsIndex>) {
	fixture_index_expiring_in(FAR_EXPIRY).await
}

/// 試験の配信を立て、断片の URL の期限が今から `left` の目録を作る。
pub async fn fixture_index_expiring_in(left: Duration) -> (HlsServer, Arc<HlsIndex>) {
	let expires = now() + left.as_secs() as i64;
	let server = HlsServer::start_fixture(&fixture_path(), Some(expires)).await;
	let index = build_index(&client(), server.playlist(), &index_config(), None, None)
		.await
		.unwrap();
	(server, Arc::new(index))
}

/// 必ず失敗する `UrlRefresher` (取り直しが起きない試験に使う)。
pub struct FailingRefresher;

#[async_trait]
impl UrlRefresher for FailingRefresher {
	/// 常に `ResolveError::Unavailable`。
	async fn refresh(
		&self,
		_key: &TrackKey,
		_format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		Err(ResolveError::Unavailable)
	}
}

/// 取り直しの起きない入力を作る。
pub fn request(server: &HlsServer, index: &Arc<HlsIndex>) -> HlsRequest {
	request_with_refresher(server, index, Arc::new(FailingRefresher))
}

/// 取り直しに `refresher` を使う入力を作る。
pub fn request_with_refresher(
	server: &HlsServer,
	index: &Arc<HlsIndex>,
	refresher: Arc<dyn UrlRefresher>,
) -> HlsRequest {
	request_with(server, index, refresher, chunk_config())
}

/// 設定を指定して入力を作る。
pub fn request_with(
	server: &HlsServer,
	index: &Arc<HlsIndex>,
	refresher: Arc<dyn UrlRefresher>,
	chunk: ChunkConfig,
) -> HlsRequest {
	HlsRequest::new(
		client(),
		soundcloud_stream(server.playlist_url().as_str()),
		Arc::clone(index),
		refresher,
		chunk,
		hls_config(server),
	)
}

/// 頭から終わりまで読む。失敗なら panic する。
pub async fn read_all(mut stream: HlsStream) -> Vec<u8> {
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	out
}

/// 見出しと中身の先頭を、合わせて `READ_SOME_BYTES` まで読む (中身の取得を起こす)。
pub async fn read_some(mut stream: HlsStream) -> Vec<u8> {
	let mut out = Vec::new();
	let mut buf = vec![0u8; 1024];
	while out.len() < READ_SOME_BYTES {
		let n = stream.read(&mut buf).await.unwrap();
		if n == 0 {
			break;
		}
		out.extend_from_slice(&buf[..n]);
	}
	out
}

/// 配信が落ち着くまで待つ。同期の文脈 (`block_in_place` の中) で使う。
///
/// - 応答の途中の要求が無く、受けた要求の数が `QUIET_ROUNDS` 回続けて変わらなければ落ち着いたとみなす
/// - `QUIET_MAX_ROUNDS` 回で落ち着かなければ false
pub fn wait_for_quiet(server: &HlsServer) -> bool {
	let mut last = server.requests().len();
	let mut stable = 0;
	for _ in 0..QUIET_MAX_ROUNDS {
		std::thread::sleep(QUIET_POLL);
		let now = server.requests().len();
		if server.in_flight() == 0 && now == last {
			stable += 1;
			if stable >= QUIET_ROUNDS {
				return true;
			}
		} else {
			stable = 0;
		}
		last = now;
	}
	false
}

/// 終わりまで読み、記録された失敗を返す。
pub async fn read_until_error(request: HlsRequest) -> Option<Arc<ChunkError>> {
	let failure = request.failure();
	let mut stream = request.into_stream();
	let mut out = Vec::new();
	let _ = stream.read_to_end(&mut out).await;
	failure.get()
}

/// 目録の並び (見出し + 各断片の中身) を手元のファイルから組んだもの。
pub fn expected_virtual_bytes(server: &HlsServer, index: &HlsIndex) -> Vec<u8> {
	let mut out = index.head().to_vec();
	for (i, segment) in index.segments().iter().enumerate() {
		let file = server.file(server.segment_path(i));
		let start = segment.payload_start() as usize;
		out.extend_from_slice(&file[start..start + segment.payload_len() as usize]);
	}
	out
}

/// 再生の位置 `at` を含む断片 (`EXTINF` の累計で決める)。
pub fn segment_containing(index: &HlsIndex, at: Duration) -> &IndexedSegment {
	let mut elapsed = Duration::ZERO;
	for segment in index.segments() {
		elapsed += segment.duration();
		if at < elapsed {
			return segment;
		}
	}
	index.segments().last().unwrap()
}

/// 断片の番号。
pub fn index_of(index: &HlsIndex, segment: &IndexedSegment) -> usize {
	index
		.segments()
		.iter()
		.position(|s| std::ptr::eq(s, segment))
		.unwrap()
}

/// `HlsStream` を、読み手が求めた分だけ読む同期の `MediaSource` にする包み。
///
/// - `AsyncAdapterStream` はリングバッファを埋めるまで先に読むため、取得したバイト数を数える試験ではこれを使う
/// - `Handle::block_on` で読むため、実行器の外 (`block_in_place` の中) で使う
pub struct PullSource {
	stream: HlsStream,
	handle: Handle,
	len: u64,
}

impl Read for PullSource {
	fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
		self.handle.block_on(self.stream.read(buf))
	}
}

impl Seek for PullSource {
	fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
		self.handle.block_on(self.stream.seek(pos))
	}
}

impl MediaSource for PullSource {
	fn is_seekable(&self) -> bool {
		true
	}

	fn byte_len(&self) -> Option<u64> {
		Some(self.len)
	}
}

/// メディアを開き、音声のトラックの番号を返す。
pub fn probe(source: Box<dyn MediaSource>) -> (Box<dyn FormatReader>, u32) {
	let stream = MediaSourceStream::new(source, MediaSourceStreamOptions::default());
	let format = symphonia::default::get_probe()
		.probe(
			&Hint::new(),
			stream,
			FormatOptions::default(),
			MetadataOptions::default(),
		)
		.unwrap();
	let track = format.default_track(TrackType::Audio).unwrap().id;
	(format, track)
}

/// 読み手が求めた分だけ読む包みで symphonia に開かせる。`block_in_place` の中で呼ぶ。
pub fn open_with_symphonia(request: HlsRequest, total_len: u64) -> (Box<dyn FormatReader>, u32) {
	let source = PullSource {
		stream: request.into_stream(),
		handle: Handle::current(),
		len: total_len,
	};
	probe(Box::new(source))
}

/// 本番と同じ `Compose::create_async` の包みで symphonia に開かせる。`block_in_place` の中で呼ぶ。
pub fn open_through_adapter(mut request: HlsRequest) -> (Box<dyn FormatReader>, u32) {
	let stream = Handle::current().block_on(request.create_async()).unwrap();
	probe(stream.input)
}

/// 次のパケットを 1 つ読む。終わりや失敗なら panic する。
pub fn decode_one_packet(format: &mut Box<dyn FormatReader>) -> Packet {
	format.next_packet().unwrap().expect("パケットがありません")
}

/// トラックの時刻を秒にする。
pub fn seconds_of(format: &dyn FormatReader, track: u32, ts: Timestamp) -> f64 {
	let base = format
		.tracks()
		.iter()
		.find(|t| t.id == track)
		.and_then(|t| t.time_base)
		.unwrap();
	base.calc_time(ts).unwrap().as_secs_f64()
}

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
	build_index, fetch_key, parse_fragment, parse_init, Encryption, HlsIndex, HlsRefreshConfig,
	HlsRequest, HlsStream, IndexedSegment, SegmentCipher,
};
use watapachi_bot::config::{HlsSourceConfig, SoundCloudConfig};
use watapachi_bot::domain::{HlsCookie, ResolveError, ResolvedStream, TrackKey};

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
		encryption: Encryption::Reject,
	}
}

/// 試験の配信を許す、AES-128 の一覧を受け付ける取り直しの設定。
pub fn encrypted_hls_config(server: &HlsServer) -> HlsRefreshConfig {
	HlsRefreshConfig {
		encryption: Encryption::AllowAes128,
		..hls_config(server)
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

/// 暗号化の試験の鍵。
pub const TEST_KEY: [u8; 16] = *b"0123456789abcdef";
/// 暗号化の試験の IV (一覧の `IV=0x…` に書く値)。
pub const TEST_IV: [u8; 16] = [
	0x2C, 0x88, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0x10, 0x32, 0x54, 0x76, 0x98, 0xBA,
];
/// 取り直した一覧の鍵。
pub const FRESH_KEY: [u8; 16] = *b"fedcba9876543210";
/// 取り直した一覧の IV。
pub const FRESH_IV: [u8; 16] = [0x5A; 16];
/// 暗号化の試験の鍵のファイルの名前。
pub const KEY_FILE: &str = "key.bin";
/// 取り直した一覧の鍵のファイルの名前。
pub const FRESH_KEY_FILE: &str = "key2.bin";
/// 取り直した一覧の鍵の道。
pub const FRESH_KEY_PATH: &str = "/key2.bin";
/// 一覧の道。
pub const PLAYLIST_PATH: &str = "/playlist.m3u8";
/// 鍵と断片に付ける Cookie。
pub const TEST_COOKIE: &str = "domand_bid=b";
/// 取り直しの解決結果の Cookie。
pub const FRESH_COOKIE: &str = "domand_bid=fresh";
/// AES の区切りの大きさ。
pub const BLOCK: usize = 16;
/// MP4 の箱の見出しの大きさ (大きさ 4 バイト + 種類 4 バイト)。
const BOX_HEADER: usize = 8;

/// `data` を AES-128-CBC (PKCS#7) で暗号化する。
pub fn encrypt(data: &[u8], key: [u8; 16], iv: [u8; 16]) -> Vec<u8> {
	use cbc::cipher::block_padding::Pkcs7;
	use cbc::cipher::{BlockModeEncrypt, KeyIvInit};
	cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into()).encrypt_padded_vec::<Pkcs7>(data)
}

/// 16 進の文字列にする。
fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// 試験の断片のファイルの中身。
pub fn fixture_file(name: &str) -> Vec<u8> {
	std::fs::read(std::path::Path::new(&fixture_path()).join(name)).unwrap()
}

/// 断片 `first` の後ろに、断片 `second` の `moof` から後ろ (`moof` + `mdat` の組) を足した断片を作る。
///
/// - `trun` の `data_offset` は `moof` からの位置のため、組を動かしても中身の位置は正しいまま
pub fn doubled_fragment(first: &[u8], second: &[u8]) -> Vec<u8> {
	let mut out = first.to_vec();
	out.extend_from_slice(&second[top_box_offset(second, b"moof")..]);
	out
}

/// 断片の最上位の箱のうち、最初の `kind` の位置。
pub fn top_box_offset(data: &[u8], kind: &[u8; 4]) -> usize {
	let mut offset = 0;
	while offset + 8 <= data.len() {
		let size = u32::from_be_bytes(data[offset..offset + 4].try_into().unwrap()) as usize;
		if &data[offset + 4..offset + 8] == kind {
			return offset;
		}
		assert!(size >= 8, "箱の大きさが不正");
		offset += size;
	}
	panic!("箱が見つからない");
}

/// 仮想のファイルの期待値。断片ごとに、元の試験の断片 (`sources` の名前の順) の中身をつなぐ。
///
/// - 中身の位置は目録でなく、元の断片をそれぞれ `parse_fragment` で読んで決める (目録の誤りを見逃さないため)
pub fn expected_from_sources(index: &HlsIndex, sources: &[Vec<String>]) -> Vec<u8> {
	let init = parse_init(&fixture_file("init.mp4")).unwrap();
	let mut out = index.head().to_vec();
	for names in sources {
		for name in names {
			let file = fixture_file(name);
			let info = parse_fragment(&file, &init).unwrap();
			let start = info.payload_start as usize;
			out.extend_from_slice(&file[start..start + info.payload_len as usize]);
		}
	}
	out
}

/// 試験の断片 `name` の平文 (`overrides` にあればその中身)。
pub fn plain_file(name: &str, overrides: &[(&str, Vec<u8>)]) -> Vec<u8> {
	overrides
		.iter()
		.find(|(n, _)| *n == name)
		.map(|(_, data)| data.clone())
		.unwrap_or_else(|| fixture_file(name))
}

/// 試験の一覧に、`EXT-X-MAP` の後へ `EXT-X-KEY:METHOD=AES-128,URI="<key_file>",IV=0x…` を足したもの。
pub fn encrypted_playlist(key_file: &str, iv: [u8; 16]) -> String {
	let original = String::from_utf8(fixture_file("playlist.m3u8")).unwrap();
	let mut playlist = String::new();
	for line in original.lines() {
		playlist.push_str(line);
		playlist.push('\n');
		if line.starts_with("#EXT-X-MAP:") {
			playlist.push_str(&format!(
				"#EXT-X-KEY:METHOD=AES-128,URI=\"{key_file}\",IV=0x{}\n",
				hex(&iv)
			));
		}
	}
	playlist
}

/// 試験の一覧の断片のファイルの名前 (一覧の順)。
pub fn segment_names() -> Vec<String> {
	String::from_utf8(fixture_file("playlist.m3u8"))
		.unwrap()
		.lines()
		.filter(|line| !line.is_empty() && !line.starts_with('#'))
		.map(str::to_owned)
		.collect()
}

/// 試験の断片を `TEST_KEY` で暗号化して置いた場所を作る。初期化の断片は暗号化しない。
fn encrypted_dir(overrides: &[(&str, Vec<u8>)]) -> tempfile::TempDir {
	let dir = tempfile::tempdir().unwrap();
	std::fs::write(dir.path().join("init.mp4"), fixture_file("init.mp4")).unwrap();
	std::fs::write(dir.path().join(KEY_FILE), TEST_KEY).unwrap();
	for name in segment_names() {
		let plain = plain_file(&name, overrides);
		std::fs::write(dir.path().join(&name), encrypt(&plain, TEST_KEY, TEST_IV)).unwrap();
	}
	std::fs::write(
		dir.path().join("playlist.m3u8"),
		encrypted_playlist(KEY_FILE, TEST_IV),
	)
	.unwrap();
	dir
}

/// 暗号化した配信と、同じ平文の暗号化しない配信の組。
pub struct EncryptedFixture {
	/// 暗号化した配信
	pub server: HlsServer,
	/// 暗号化した配信の目録 (鍵を持つ)
	pub index: Arc<HlsIndex>,
	/// 同じ平文を暗号化せずに配る配信
	pub plain_server: HlsServer,
	/// 暗号化しない配信の目録
	pub plain_index: Arc<HlsIndex>,
	/// 暗号化した断片の置き場所 (配信を止めるまで消さない)
	_dir: tempfile::TempDir,
}

impl EncryptedFixture {
	/// 暗号化しない配信の入力で、頭から終わりまで読んだもの。
	pub async fn plain_bytes(&self) -> Vec<u8> {
		read_all(request(&self.plain_server, &self.plain_index).into_stream()).await
	}

	/// 暗号化しない配信の入力を作る。
	pub fn plain_request(&self) -> HlsRequest {
		request(&self.plain_server, &self.plain_index)
	}
}

/// 暗号化した配信と暗号化しない配信を立て、それぞれの目録を作る。`overrides` の断片は両方で差し替える。
///
/// - 暗号化した配信の鍵は `TEST_COOKIE` が無ければ 403。鍵は目録を作るときに 1 回だけ取る
pub async fn encrypted_fixture(overrides: &[(&str, Vec<u8>)]) -> EncryptedFixture {
	encrypted_fixture_with_plain(overrides, overrides).await
}

/// 暗号化した配信だけに `overrides` を当てた組を作る。暗号化しない配信は差し替えない。
///
/// - 暗号化しない目録が受け付けない断片 (`moof` + `mdat` の組が 2 つの断片など) の試験に使う。
///   暗号化しない側は比べる相手にならない
pub async fn encrypted_only_fixture(overrides: &[(&str, Vec<u8>)]) -> EncryptedFixture {
	encrypted_fixture_with_plain(overrides, &[]).await
}

/// 暗号化した配信に `overrides`、暗号化しない配信に `plain_overrides` を当てて組を作る。
async fn encrypted_fixture_with_plain(
	overrides: &[(&str, Vec<u8>)],
	plain_overrides: &[(&str, Vec<u8>)],
) -> EncryptedFixture {
	let plain_server = HlsServer::start_fixture(&fixture_path(), None).await;
	for (name, data) in plain_overrides {
		plain_server.replace_file(&format!("/{name}"), data.clone());
	}
	let plain_index = build_index(
		&client(),
		plain_server.playlist(),
		&index_config(),
		None,
		None,
	)
	.await
	.unwrap();
	let dir = encrypted_dir(overrides);
	let server = HlsServer::start_fixture(&dir.path().to_string_lossy(), None).await;
	server.require_cookie(&format!("/{KEY_FILE}"), TEST_COOKIE);
	let playlist = server.playlist();
	let key_ref = playlist.key().expect("鍵の印がありません").clone();
	let key = fetch_key(
		&client(),
		key_ref.uri(),
		&server.policy(),
		Some(TEST_COOKIE),
		Duration::from_secs(5),
	)
	.await
	.unwrap();
	let cipher = SegmentCipher::new(key, key_ref.iv(), playlist.media_sequence());
	let index = build_index(
		&client(),
		playlist,
		&index_config(),
		Some(cipher),
		Some(TEST_COOKIE),
	)
	.await
	.unwrap();
	assert!(index.cipher().is_some());
	EncryptedFixture {
		server,
		index: Arc::new(index),
		plain_server,
		plain_index: Arc::new(plain_index),
		_dir: dir,
	}
}

/// 暗号化した配信の入力を作る。解決結果の `hls_cookie` は `TEST_COOKIE`。
pub fn encrypted_request(
	fixture: &EncryptedFixture,
	refresher: Arc<dyn UrlRefresher>,
) -> HlsRequest {
	let mut stream = soundcloud_stream(fixture.server.playlist_url().as_str());
	stream.hls_cookie = Some(HlsCookie::from(TEST_COOKIE));
	HlsRequest::new(
		client(),
		stream,
		Arc::clone(&fixture.index),
		refresher,
		chunk_config(),
		encrypted_hls_config(&fixture.server),
	)
}

/// 取り直した後の一覧が別の鍵 (`FRESH_KEY`・`FRESH_IV`) を指し、取り直した URL の断片をその鍵で暗号化して配るようにする。
///
/// - 取り直しの一覧と新しい鍵は `FRESH_COOKIE` が無ければ 403
/// - 古い URL は `forbid_after(forbid_from)` で 403 にする
pub fn switch_to_fresh_key(fixture: &EncryptedFixture, forbid_from: usize) {
	let server = &fixture.server;
	server.replace_file(
		PLAYLIST_PATH,
		encrypted_playlist(FRESH_KEY_FILE, FRESH_IV).into_bytes(),
	);
	server.replace_file(FRESH_KEY_PATH, FRESH_KEY.to_vec());
	server.require_cookie(FRESH_KEY_PATH, FRESH_COOKIE);
	server.require_cookie(PLAYLIST_PATH, FRESH_COOKIE);
	for (i, name) in segment_names().iter().enumerate() {
		let plain = plain_file(name, &[]);
		server.replace_fresh_file(server.segment_path(i), encrypt(&plain, FRESH_KEY, FRESH_IV));
	}
	server.forbid_after(forbid_from);
}

/// 断片の大きさが 16 の倍数になるよう、`moof` の前に `free` の箱を足す (中身の位置は `moof` からの相対のため変わらない)。
pub fn pad_fragment_to_block(fragment: &[u8]) -> Vec<u8> {
	let short = (BLOCK - fragment.len() % BLOCK) % BLOCK;
	if short == 0 {
		return fragment.to_vec();
	}
	let filler = if short < BOX_HEADER {
		short + BLOCK
	} else {
		short
	};
	let mut at = 0;
	while &fragment[at + 4..at + BOX_HEADER] != b"moof" {
		at += u32::from_be_bytes(fragment[at..at + 4].try_into().unwrap()) as usize;
	}
	let mut free = (filler as u32).to_be_bytes().to_vec();
	free.extend_from_slice(b"free");
	free.resize(filler, 0);
	let mut out = fragment[..at].to_vec();
	out.extend_from_slice(&free);
	out.extend_from_slice(&fragment[at..]);
	assert_eq!(out.len() % BLOCK, 0);
	out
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

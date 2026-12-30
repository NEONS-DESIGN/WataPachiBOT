//! ChunkedStream / ChunkedRequest の試験。ローカルの Range サーバーを使い、外部のネットワークは使わない。
//!
//! - 時間の判定は余裕を大きく取る (負荷の高い PC でも通るように)

#[path = "support/http_client.rs"]
mod http_client;
#[path = "support/range_server.rs"]
mod range_server;
#[path = "support/wav.rs"]
mod wav;

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use songbird::input::codecs::{get_codec_registry, get_probe};
use songbird::input::{AsyncAdapterStream, AsyncMediaSource, Compose, Input, LiveInput};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, ReadBuf};
use watapachi_bot::audio::chunked::{
	retry_delay, ChunkConfig, ChunkError, ChunkedRequest, ChunkedStream, InFlight, UrlRefresher,
	EXPIRY_RECHECK_INTERVAL, PREFETCH_RESTART_MAX,
};
use watapachi_bot::audio::first_chunk::{FirstChunk, FirstChunks};
use watapachi_bot::domain::{ResolveError, ResolvedStream, TrackKey};

use range_server::RangeServer;

/// 試験で使う format_id。
const FORMAT_ID: &str = "251";

/// 位置ごとに値が変わる試験データ。
fn data(len: usize) -> Vec<u8> {
	(0..len).map(|i| ((i * 31 + i / 251) % 251) as u8).collect()
}

fn now() -> i64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap()
		.as_secs() as i64
}

fn resolved(url: String, filesize: u64, expires_at: Option<i64>) -> ResolvedStream {
	ResolvedStream {
		key: TrackKey("dQw4w9WgXcQ".to_owned()),
		title: "title".to_owned(),
		duration_s: Some(10),
		url,
		http_headers: BTreeMap::from([("User-Agent".to_owned(), "test".to_owned())]),
		filesize,
		format_id: FORMAT_ID.to_owned(),
		expires_at,
		available_at: None,
		is_live: false,
		protocol: "https".to_owned(),
		thumbnail: None,
		webpage_url: None,
		hls: None,
		hls_cookie: None,
	}
}

fn config(chunk_size: u64) -> ChunkConfig {
	ChunkConfig {
		chunk_size,
		initial_chunk_size: 0,
		fetch_timeout: Duration::from_secs(5),
		refresh_timeout: Duration::from_secs(5),
		attempts: 3,
		refresh_margin: Duration::from_secs(300),
		available_wait_max: Duration::from_secs(60),
		expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
	}
}

/// 決まった結果を返す偽の UrlRefresher。呼ばれた回数と引数を記録する。
struct FakeRefresher {
	next: Mutex<Option<ResolvedStream>>,
	calls: AtomicU32,
	/// 応答を返し終えた回数
	completed: AtomicU32,
	format_ids: Mutex<Vec<String>>,
	delay: Duration,
}

impl FakeRefresher {
	fn new(next: Option<ResolvedStream>) -> Arc<Self> {
		Self::slow(next, Duration::ZERO)
	}

	/// 応答の前に `delay` 待つ偽実装。
	fn slow(next: Option<ResolvedStream>, delay: Duration) -> Arc<Self> {
		Arc::new(Self {
			next: Mutex::new(next),
			calls: AtomicU32::new(0),
			completed: AtomicU32::new(0),
			format_ids: Mutex::new(Vec::new()),
			delay,
		})
	}

	fn calls(&self) -> u32 {
		self.calls.load(Ordering::SeqCst)
	}

	fn completed(&self) -> u32 {
		self.completed.load(Ordering::SeqCst)
	}
}

#[async_trait]
impl UrlRefresher for FakeRefresher {
	async fn refresh(
		&self,
		_key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		self.calls.fetch_add(1, Ordering::SeqCst);
		self.format_ids.lock().unwrap().push(format_id.to_owned());
		if !self.delay.is_zero() {
			tokio::time::sleep(self.delay).await;
		}
		let next = self
			.next
			.lock()
			.unwrap()
			.clone()
			.ok_or(ResolveError::Unavailable);
		self.completed.fetch_add(1, Ordering::SeqCst);
		next
	}
}

fn open(
	stream: ResolvedStream,
	refresher: Arc<FakeRefresher>,
	config: ChunkConfig,
) -> ChunkedStream {
	ChunkedRequest::new(http_client::new_client(), stream, refresher, config).into_stream()
}

/// ChunkError を取り出す。
fn chunk_error(error: &std::io::Error) -> Option<&ChunkError> {
	error.get_ref().and_then(|e| e.downcast_ref::<ChunkError>())
}

/// 条件が成り立つまで最大 `limit` 待つ。
async fn wait_until(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
	let began = Instant::now();
	while began.elapsed() < limit {
		if condition() {
			return true;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	condition()
}

fn sorted(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
	ranges.sort();
	ranges
}

#[tokio::test]
async fn reads_whole_file_byte_exact() {
	let bytes = data(10_500);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = FakeRefresher::new(None);
	let mut stream = open(
		resolved(server.url("/a"), bytes.len() as u64, None),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	let expected: Vec<(u64, u64)> = (0..11)
		.map(|i| (i * 1000, (i * 1000 + 999).min(10_499)))
		.collect();
	assert_eq!(sorted(server.ranges()), expected);
	assert_eq!(refresher.calls(), 0);
}

#[tokio::test]
async fn size_multiple_of_chunk_has_no_extra_request() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 3000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert_eq!(
		sorted(server.ranges()),
		vec![(0, 999), (1000, 1999), (2000, 2999)]
	);
}

#[tokio::test]
async fn one_byte_file_reads() {
	let server = RangeServer::start(vec![42]).await;
	let mut stream = open(
		resolved(server.url("/a"), 1, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, vec![42]);
	assert_eq!(server.ranges(), vec![(0, 0)]);
}

#[tokio::test]
async fn seek_forward_requests_only_target_chunk() {
	let bytes = data(10_000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 10_000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let position = stream.seek(SeekFrom::Start(5500)).await.unwrap();
	assert_eq!(position, 5500);
	let mut out = vec![0u8; 100];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[5500..5600]);
	let ranges = server.ranges();
	assert_eq!(ranges.first(), Some(&(5000, 5999)));
	assert!(
		ranges.iter().all(|(start, _)| *start >= 5000),
		"手前の範囲を要求した: {ranges:?}"
	);
}

/// 読み手が待つ取得は `initial_chunk_size`、先読みは `chunk_size` で取ること。
///
/// - 曲の始めは小さく取り、続きは小さな範囲の終わりから大きく取る (範囲が重ならず、取り直しも無い)
#[tokio::test]
async fn initial_chunk_is_small_and_prefetch_continues_from_its_end() {
	let bytes = data(5000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 5000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			initial_chunk_size: 250,
			..config(1000)
		},
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	let ranges = server.ranges();
	assert_eq!(ranges.first(), Some(&(0, 249)), "最初の取得が小さくない");
	assert_eq!(
		sorted(ranges),
		vec![
			(0, 249),
			(250, 1249),
			(1250, 2249),
			(2250, 3249),
			(3250, 4249),
			(4250, 4999)
		]
	);
}

/// シークの直後の取得も `initial_chunk_size` の境界で小さく取ること。
#[tokio::test]
async fn seek_fetches_small_range_at_initial_boundary() {
	let bytes = data(10_000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 10_000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			initial_chunk_size: 250,
			..config(1000)
		},
	);
	stream.seek(SeekFrom::Start(5600)).await.unwrap();
	let mut out = vec![0u8; 100];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[5600..5700]);
	assert_eq!(server.ranges().first(), Some(&(5500, 5749)));
}

#[tokio::test]
async fn seek_backward_reads_correct_bytes() {
	let bytes = data(10_000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 10_000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut head = vec![0u8; 5500];
	stream.read_exact(&mut head).await.unwrap();
	assert_eq!(head, bytes[..5500]);

	stream.seek(SeekFrom::Start(1200)).await.unwrap();
	let mut out = vec![0u8; 300];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[1200..1500]);

	let position = stream.seek(SeekFrom::Current(-1000)).await.unwrap();
	assert_eq!(position, 500);
	let mut out = vec![0u8; 1000];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[500..1500]);

	// 終端まで読んでから先頭へ戻る
	stream.seek(SeekFrom::End(-10)).await.unwrap();
	let mut tail = Vec::new();
	stream.read_to_end(&mut tail).await.unwrap();
	assert_eq!(tail, bytes[9990..]);
	stream.seek(SeekFrom::Start(0)).await.unwrap();
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[..10]);
}

/// 取得中にシークしたとき、シーク前の取得結果が新しい位置のバッファにならないこと。
#[tokio::test]
async fn seek_during_pending_fetch_reads_new_position() {
	let bytes = data(10_000);
	let server = RangeServer::start(bytes.clone()).await;
	server.set_delay(Duration::from_millis(300));
	let mut stream = open(
		resolved(server.url("/a"), 10_000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	// 先頭のチャンクの取得を始めさせて、終わる前に読み取りを諦める
	let mut out = vec![0u8; 10];
	let started =
		tokio::time::timeout(Duration::from_millis(50), stream.read_exact(&mut out)).await;
	assert!(started.is_err(), "遅延中に読み取りが終わった");

	stream.seek(SeekFrom::Start(7300)).await.unwrap();
	// 中断された先頭の取得が終わる時間を過ぎてから読む
	tokio::time::sleep(Duration::from_millis(500)).await;
	let mut out = vec![0u8; 100];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[7300..7400]);
}

#[tokio::test]
async fn next_chunk_is_prefetched_at_half() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 3000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 400];
	stream.read_exact(&mut out).await.unwrap();
	// 取得は読み取りの中でだけ始まるため、読み取りの直後に見れば先読みの有無が分かる
	assert_eq!(stream.in_flight(), None, "半分より前に先読みした");
	assert_eq!(server.ranges(), vec![(0, 999)]);

	let mut out = vec![0u8; 200];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(
		stream.in_flight(),
		Some(InFlight {
			start: 1000,
			end: 2000,
			prefetch: true,
		}),
		"半分を過ぎても先読みを始めていない"
	);
	// これ以上読まずに次のチャンクの要求が届くこと
	let prefetched = wait_until(Duration::from_secs(3), || {
		server.ranges().contains(&(1000, 1999))
	})
	.await;
	assert!(prefetched, "先読みしていない: {:?}", server.ranges());
	assert!(!server.ranges().contains(&(2000, 2999)));
}

/// 先読みが失敗して終わっていても、読み手がそのチャンクに達したときに取り直すこと。
///
/// - 先読みは読み手より数十秒早く走るため、その間の一時的な回線断で入力全体を失敗させない
#[tokio::test]
async fn failed_prefetch_is_fetched_again_when_needed() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	server.fail_disconnect(1);
	let mut out = vec![0u8; 590];
	stream.read_exact(&mut out).await.unwrap();
	let prefetched = wait_until(Duration::from_secs(3), || {
		server.ranges().contains(&(1000, 1999))
	})
	.await;
	assert!(prefetched, "先読みしていない: {:?}", server.ranges());
	// 先読みのタスクが失敗で終わるのを待つ
	tokio::time::sleep(Duration::from_millis(300)).await;

	let mut rest = Vec::new();
	stream.read_to_end(&mut rest).await.unwrap();
	assert_eq!(rest, bytes[600..]);
	let refetched = server
		.ranges()
		.iter()
		.filter(|range| **range == (1000, 1999))
		.count();
	assert_eq!(refetched, 2, "取り直していない: {:?}", server.ranges());
}

/// 失敗した先読みの取り直しは 1 回だけで、それも失敗したら入力を失敗させること。
///
/// - 取り直しが先読みの扱いを引き継ぐと、失敗のたびに取り直しが続いてトラックが終わらない
#[tokio::test]
async fn failed_prefetch_is_fetched_again_only_once() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	// 先読みと、その取り直しの 2 回を失敗させる。
	// 応答を遅らせ、読み手が先読みの失敗より先にバッファの終わりへ着くようにする
	// (バッファから返す間に失敗を見つけると、読み手が達する前に取り直すため)
	server.set_delay(Duration::from_millis(300));
	server.fail_disconnect(2);
	let mut rest = Vec::new();
	let error = stream.read_to_end(&mut rest).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Request(_))),
		"想定外のエラー: {error:?}"
	);
	assert_eq!(
		rest,
		bytes[10..1000],
		"失敗の前に先頭のチャンクを読み切ること"
	);
	let fetched = server
		.ranges()
		.iter()
		.filter(|range| **range == (1000, 1999))
		.count();
	assert_eq!(fetched, 2, "取り直しの回数が違う: {:?}", server.ranges());
	assert!(stream.failure().get().is_some(), "失敗が記録されていない");
}

#[tokio::test]
async fn transient_failure_is_retried() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_disconnect(1);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	let ranges = server.ranges();
	assert_eq!(ranges[0], (0, 999));
	assert_eq!(ranges[1], (0, 999));
}

#[tokio::test]
async fn failure_after_attempts_returns_error() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes).await;
	server.fail_disconnect(100);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		chunk_error(&error).is_some(),
		"ChunkError ではない: {error:?}"
	);
	assert_eq!(server.ranges(), vec![(0, 999); 3]);
}

#[tokio::test]
async fn forbidden_triggers_refresh_and_same_range() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_forbidden(1);
	let refresher = FakeRefresher::new(Some(resolved(server.url("/b"), 2500, Some(now() + 3600))));
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	assert_eq!(refresher.calls(), 1);
	assert_eq!(
		*refresher.format_ids.lock().unwrap(),
		vec![FORMAT_ID.to_owned()]
	);
	let requests = server.requests();
	assert_eq!(requests[0].path, "/a");
	assert_eq!(requests[0].range, Some((0, 999)));
	assert_eq!(requests[1].path, "/b");
	assert_eq!(requests[1].range, Some((0, 999)));
	assert!(requests[1..].iter().all(|r| r.path == "/b"));
}

/// 期限が近い URL は先読みのときに取り直し、取り直しを待たずに今の URL で先読みすること。
/// 取り直しが終わった後の取得は新しい URL を使うこと。最初の読み取りは取り直しを始めないこと。
#[tokio::test]
async fn near_expiry_refresh_runs_beside_prefetch() {
	let refresh_delay = Duration::from_millis(500);
	let bytes = data(3500);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = FakeRefresher::slow(
		Some(resolved(server.url("/b"), 3500, Some(now() + 3600))),
		refresh_delay,
	);
	let mut stream = open(
		resolved(server.url("/a"), 3500, Some(now() + 10)),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut head = vec![0u8; 400];
	stream.read_exact(&mut head).await.unwrap();
	assert_eq!(refresher.calls(), 0, "最初の読み取りで取り直した");
	// 半分を過ぎて先読みを始め、先読みの範囲の終わりまで読む (取り直しの待ちより短く終わること)
	let began = Instant::now();
	let mut more = vec![0u8; 1600];
	stream.read_exact(&mut more).await.unwrap();
	assert_eq!(&more[..], &bytes[400..2000]);
	assert!(
		began.elapsed() < refresh_delay,
		"先読みが取り直しを待った: {:?}",
		began.elapsed()
	);
	let requests = server.requests();
	assert_eq!(requests[0].path, "/a");
	assert_eq!(requests[1].range, Some((1000, 1999)));
	assert_eq!(
		requests[1].path, "/a",
		"先読みが取り直しを待った: {requests:?}"
	);
	assert_eq!(refresher.calls(), 1);

	// 取り直しが終わった後の取得は新しい URL を使う
	let refreshed = wait_until(Duration::from_secs(3), || refresher.completed() == 1).await;
	assert!(refreshed, "取り直しが終わらない");
	stream.seek(SeekFrom::Start(3000)).await.unwrap();
	let mut tail = Vec::new();
	stream.read_to_end(&mut tail).await.unwrap();
	assert_eq!(tail, bytes[3000..]);
	let requests = server.requests();
	let last = requests.last().unwrap();
	assert_eq!(
		last.path, "/b",
		"取り直した URL を使っていない: {requests:?}"
	);
	assert_eq!(refresher.calls(), 1);
}

#[tokio::test]
async fn refresh_with_changed_filesize_fails() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes).await;
	server.fail_forbidden(1);
	let refresher = FakeRefresher::new(Some(resolved(server.url("/b"), 2501, Some(now() + 3600))));
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(
			chunk_error(&error),
			Some(ChunkError::FilesizeChanged {
				old: 2500,
				new: 2501
			})
		),
		"想定外のエラー: {error:?}"
	);
	assert!(server.requests().iter().all(|r| r.path == "/a"));
}

#[tokio::test]
async fn hung_server_times_out() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes).await;
	server.set_delay(Duration::from_secs(30));
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		ChunkConfig {
			chunk_size: 1000,
			initial_chunk_size: 0,
			fetch_timeout: Duration::from_millis(300),
			refresh_timeout: Duration::from_secs(5),
			attempts: 2,
			refresh_margin: Duration::from_secs(300),
			available_wait_max: Duration::from_secs(60),
			expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
		},
	);
	let began = Instant::now();
	let mut out = vec![0u8; 10];
	let result = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut out))
		.await
		.expect("タイムアウトせずに待ち続けた");
	let error = result.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Timeout)),
		"想定外のエラー: {error:?}"
	);
	assert!(began.elapsed() >= Duration::from_millis(600));
	assert_eq!(server.ranges().len(), 2);
}

/// 内側のストリームが終端 (0 バイト) を返した回数を数える包み。
///
/// - AsyncAdapterStream の非同期側が終端に達した (ReadZero を送る) ことを、実時間の眠りなしで知るために使う
/// - 呼び方: `let ends = Arc::new(AtomicU32::new(0)); let probe = EndProbe { inner: stream, ends: Arc::clone(&ends) };`
struct EndProbe {
	inner: ChunkedStream,
	ends: Arc<AtomicU32>,
}

impl AsyncRead for EndProbe {
	/// 内側の読み取りをそのまま返す。空きのあるバッファに 1 バイトも入らずに終われば終端として数える。
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		let before = buf.filled().len();
		let wanted = buf.remaining() > 0;
		let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
		if matches!(polled, Poll::Ready(Ok(()))) && wanted && buf.filled().len() == before {
			self.ends.fetch_add(1, Ordering::SeqCst);
		}
		polled
	}
}

impl AsyncSeek for EndProbe {
	/// 内側のシークの開始をそのまま返す。
	fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> std::io::Result<()> {
		Pin::new(&mut self.inner).start_seek(position)
	}

	/// 内側のシークの完了をそのまま返す。
	fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
		Pin::new(&mut self.inner).poll_complete(cx)
	}
}

#[async_trait]
impl AsyncMediaSource for EndProbe {
	/// 内側と同じ。
	fn is_seekable(&self) -> bool {
		self.inner.is_seekable()
	}

	/// 内側と同じ。
	async fn byte_len(&self) -> Option<u64> {
		self.inner.byte_len().await
	}
}

/// 終端まで読んだ後の後方シーク。AsyncAdapterStream 経由。
///
/// - 読み手が受け取っていない古い ReadZero がシーク中に処理され、`finalised` が立ったまま残ると
///   シーク後の最初の読み取りが 0 バイト (終端) を返す
/// - シーク先のチャンクが取得に時間のかかる状態にして、空のバッファを読む状況を作る
/// - 非同期側が終端に達したことは `EndProbe` で確かめてからシークする
#[test]
fn backward_seek_after_reaching_end_through_adapter() {
	/// 非同期側が終端に達するのを待つ上限。
	const END_LIMIT: Duration = Duration::from_secs(5);
	/// 終端に達したかを見直す間隔。
	const END_POLL: Duration = Duration::from_millis(5);
	/// 終端の読み取りから ReadZero を送り終えるまでの猶予。
	const SEND_GRACE: Duration = Duration::from_millis(50);
	let runtime = tokio::runtime::Builder::new_multi_thread()
		.worker_threads(2)
		.enable_all()
		.build()
		.unwrap();
	let bytes = data(3000);
	let server = runtime.block_on(RangeServer::start(bytes.clone()));
	server.set_delay(Duration::from_millis(200));
	let _guard = runtime.enter();
	let stream = open(
		resolved(server.url("/a"), 3000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let ends = Arc::new(AtomicU32::new(0));
	let probe = EndProbe {
		inner: stream,
		ends: Arc::clone(&ends),
	};
	let mut adapter = AsyncAdapterStream::new(Box::new(probe), 64 * 1024);

	let mut first = vec![0u8; 3000];
	adapter.read_exact(&mut first).unwrap();
	assert_eq!(first, bytes);
	// 非同期側が終端に達して ReadZero を送るのを待つ
	let began = Instant::now();
	while ends.load(Ordering::SeqCst) == 0 {
		assert!(began.elapsed() < END_LIMIT, "非同期側が終端に達していない");
		std::thread::sleep(END_POLL);
	}
	std::thread::sleep(SEND_GRACE);

	let position = adapter.seek(SeekFrom::Start(0)).unwrap();
	assert_eq!(position, 0);
	let mut second = vec![0u8; 3000];
	adapter.read_exact(&mut second).unwrap();
	assert_eq!(second, bytes);

	adapter.seek(SeekFrom::Start(1500)).unwrap();
	let mut third = vec![0u8; 500];
	adapter.read_exact(&mut third).unwrap();
	assert_eq!(third, bytes[1500..2000]);
}

/// AsyncAdapterStream 経由で取得が失敗したとき、読み取りの終了後に失敗を取り出せること。
///
/// - アダプターは読み取りのエラーを終端と区別しないため、共有の失敗の記録で判別する
#[test]
fn adapter_failure_is_observable_after_read_ends() {
	let runtime = tokio::runtime::Builder::new_multi_thread()
		.worker_threads(2)
		.enable_all()
		.build()
		.unwrap();
	let bytes = data(3000);
	let server = runtime.block_on(RangeServer::start(bytes.clone()));
	let _guard = runtime.enter();
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(server.url("/a"), 3000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let failure = request.failure();
	assert!(failure.get().is_none());
	// 非同期側は先読みでリングバッファを埋めるため、途中からの注入は競合する。最初から失敗させる
	server.fail_disconnect(100);
	let mut adapter = AsyncAdapterStream::new(Box::new(request.into_stream()), 64 * 1024);

	// 読み手から見ると終端 (0 バイト) かエラーで終わり、失敗と区別できない
	let mut rest = Vec::new();
	let _ = adapter.read_to_end(&mut rest);
	assert!(rest.len() < bytes.len());
	let recorded = failure.get().expect("失敗が記録されていない");
	assert!(
		matches!(*recorded, ChunkError::Request(_)),
		"想定外のエラー: {recorded:?}"
	);
}

/// 取得の失敗の文言に URL (署名を含む) が出ないこと。
#[tokio::test]
async fn error_text_does_not_contain_url() {
	// 閉じたポートへ接続させて reqwest のエラーを起こす
	let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	let port = listener.local_addr().unwrap().port();
	drop(listener);
	let secret = "SECRETSIG123";
	let url = format!("http://127.0.0.1:{port}/videoplayback?sig={secret}&ip=192.0.2.1");
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(url, 2500, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let failure = request.failure();
	let mut stream = request.into_stream();
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	let texts = [
		error.to_string(),
		format!("{error:?}"),
		failure
			.get()
			.map(|e| format!("{e} {e:?}"))
			.unwrap_or_default(),
	];
	assert!(!texts[2].is_empty(), "失敗が記録されていない");
	for text in texts {
		assert!(!text.contains(secret), "URL が含まれる: {text}");
		assert!(!text.contains("videoplayback"), "URL が含まれる: {text}");
	}
}

/// 一部の範囲に 200 (全体) で答えたら受け付けないこと。
#[tokio::test]
async fn partial_range_answered_with_200_is_rejected() {
	let server = RangeServer::start(data(2500)).await;
	server.set_ignore_range(true);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Status(200))),
		"想定外のエラー: {error:?}"
	);
}

/// 206 の Content-Length が要求の範囲と違えば、本文を読まずに受け付けないこと。
///
/// - サーバーは本文の途中で止まる。本文を読んでから長さを確かめる実装は `Timeout` になり、
///   ヘッダーで確かめる実装だけが `Length` を返す
#[tokio::test]
async fn content_length_mismatch_is_rejected() {
	let server = RangeServer::start(data(2500)).await;
	server.set_oversized_stall(true);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			fetch_timeout: Duration::from_secs(1),
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(
			chunk_error(&error),
			Some(ChunkError::Length {
				got: 1001,
				expected: 1000
			})
		),
		"想定外のエラー: {error:?}"
	);
}

/// 範囲がファイル全体なら 200 を受け付けること。
#[tokio::test]
async fn whole_file_answered_with_200_is_accepted() {
	let bytes = data(800);
	let server = RangeServer::start(bytes.clone()).await;
	server.set_ignore_range(true);
	let mut stream = open(
		resolved(server.url("/a"), 800, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
}

/// 全長 0 の入力は作成で失敗すること。
#[tokio::test]
async fn zero_filesize_is_rejected() {
	let server = RangeServer::start(Vec::new()).await;
	let mut request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(server.url("/a"), 0, None),
		FakeRefresher::new(None),
		config(1000),
	);
	assert!(request.create_async().await.is_err());
	assert!(server.requests().is_empty());
}

/// 期限前の取り直しに失敗しても、期限前なら今の URL で読み続けること。
/// 取り直しはチャンクごとには行わない。
#[tokio::test]
async fn failed_near_expiry_refresh_keeps_current_url() {
	let bytes = data(3500);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = FakeRefresher::new(None);
	let mut stream = open(
		resolved(server.url("/a"), 3500, Some(now() + 120)),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	assert_eq!(refresher.calls(), 1);
	assert!(server.requests().iter().all(|r| r.path == "/a"));
}

/// 取り直した期限がまだ余裕の内側でも、チャンクごとに取り直さないこと。
#[tokio::test]
async fn near_expiry_check_is_rate_limited() {
	let bytes = data(3500);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = FakeRefresher::new(Some(resolved(server.url("/b"), 3500, Some(now() + 120))));
	let mut stream = open(
		resolved(server.url("/a"), 3500, Some(now() + 60)),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	// 取り直しは先読みのときに別のタスクで始まるため、終わるのを待ってから数える
	let refreshed = wait_until(Duration::from_secs(3), || refresher.completed() >= 1).await;
	assert!(refreshed, "取り直しが終わらない");
	assert_eq!(refresher.calls(), 1);
	// 最初の読み取りは今の URL で取り、取り直しが終わった後は取り直した URL を使う
	let requests = server.requests();
	assert_eq!(requests[0].path, "/a");
	assert_eq!(requests.last().unwrap().path, "/b", "{requests:?}");
}

/// 期限が近くても、読み手が待つ取得は取り直し (ワーカーの解決) を待たないこと。
#[tokio::test]
async fn first_read_does_not_wait_for_near_expiry_refresh() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = FakeRefresher::slow(
		Some(resolved(server.url("/b"), 2500, Some(now() + 3600))),
		Duration::from_secs(30),
	);
	let mut stream = open(
		resolved(server.url("/a"), 2500, Some(now() + 10)),
		refresher,
		config(1000),
	);
	let began = Instant::now();
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	assert_eq!(&first[..], &bytes[..16]);
	assert!(
		began.elapsed() < Duration::from_secs(1),
		"最初の読み取りが取り直しを待った: {:?}",
		began.elapsed()
	);
	assert_eq!(server.requests()[0].path, "/a");
}

/// 応答しない取り直しは `refresh_timeout` で打ち切ること。
#[tokio::test]
async fn hung_refresh_times_out() {
	let server = RangeServer::start(data(2500)).await;
	server.fail_forbidden(1);
	let refresher = FakeRefresher::slow(
		Some(resolved(server.url("/b"), 2500, None)),
		Duration::from_secs(30),
	);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		refresher,
		ChunkConfig {
			refresh_timeout: Duration::from_millis(300),
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	let result = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut out))
		.await
		.expect("取り直しを待ち続けた");
	let error = result.unwrap_err();
	assert!(
		matches!(
			chunk_error(&error),
			Some(ChunkError::Refresh(ResolveError::Timeout))
		),
		"想定外のエラー: {error:?}"
	);
}

/// `available_at` を持つ解決結果。
fn resolved_available(url: String, filesize: u64, available_at: Option<i64>) -> ResolvedStream {
	let mut stream = resolved(url, filesize, None);
	stream.available_at = available_at;
	stream
}

#[tokio::test]
async fn waits_until_available_at_before_first_fetch() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let available_at = now() + 2;
	let began = Instant::now();
	let mut stream = open(
		resolved_available(server.url("/a"), 3000, Some(available_at)),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	assert_eq!(&first[..], &bytes[..16]);
	let first_request = server.request_times()[0];
	assert!(first_request >= UNIX_EPOCH + Duration::from_secs(available_at as u64));
	assert!(began.elapsed() < Duration::from_secs(6));
}

#[tokio::test]
async fn available_wait_is_capped() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes).await;
	let began = Instant::now();
	let mut stream = open(
		resolved_available(server.url("/a"), 2000, Some(now() + 3600)),
		FakeRefresher::new(None),
		ChunkConfig {
			available_wait_max: Duration::from_secs(1),
			..config(1000)
		},
	);
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	let elapsed = began.elapsed();
	assert!(elapsed >= Duration::from_millis(900), "{elapsed:?}");
	assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

#[tokio::test]
async fn past_available_at_does_not_wait() {
	let server = RangeServer::start(data(2000)).await;
	let began = Instant::now();
	let mut stream = open(
		resolved_available(server.url("/a"), 2000, Some(now() - 30)),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	assert!(began.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn available_wait_applies_once_across_chunks() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let available_at = now() + 2;
	let mut stream = open(
		resolved_available(server.url("/a"), 3000, Some(available_at)),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	let limit = UNIX_EPOCH + Duration::from_secs(available_at as u64);
	assert!(server.request_times().iter().all(|t| *t >= limit));
}

#[tokio::test]
async fn refresh_with_available_at_waits_before_next_fetch() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_forbidden(1);
	let available_at = now() + 2;
	let refresher = FakeRefresher::new(Some(resolved_available(
		server.url("/b"),
		2000,
		Some(available_at),
	)));
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		Arc::clone(&refresher),
		config(1000),
	);
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	assert_eq!(&first[..], &bytes[..16]);
	assert_eq!(refresher.calls(), 1);
	let limit = UNIX_EPOCH + Duration::from_secs(available_at as u64);
	let after_refresh: Vec<_> = server
		.requests()
		.into_iter()
		.filter(|r| r.path == "/b")
		.collect();
	assert!(!after_refresh.is_empty());
	assert!(after_refresh.iter().all(|r| r.at >= limit));
}

/// 期限前の取り直しで得た URL の `available_at` が先なら、今の URL で待たずに読み続け、
/// 時刻が来てから新しい URL に差し替えること。
#[tokio::test]
async fn early_refresh_with_future_available_at_keeps_current_url_until_ready() {
	let bytes = data(4000);
	let server = RangeServer::start(bytes.clone()).await;
	let available_at = now() + 2;
	let refresher = FakeRefresher::new(Some(resolved_available(
		server.url("/b"),
		4000,
		Some(available_at),
	)));
	let mut stream = open(
		resolved(server.url("/a"), 4000, Some(now() + 10)),
		Arc::clone(&refresher),
		config(1000),
	);
	let began = Instant::now();
	let mut first = [0u8; 16];
	stream.read_exact(&mut first).await.unwrap();
	assert_eq!(&first[..], &bytes[..16]);
	assert!(
		began.elapsed() < Duration::from_secs(1),
		"available_at まで待った: {:?}",
		began.elapsed()
	);
	// 取り直しは先読みで行う。続きを読んで先読みを走らせる
	let mut more = vec![0u8; 1500 - first.len()];
	stream.read_exact(&mut more).await.unwrap();
	assert_eq!(&more[..], &bytes[first.len()..1500]);
	assert_eq!(refresher.calls(), 1);
	assert!(
		server.requests().iter().all(|r| r.path == "/a"),
		"まだ使えない URL を使った: {:?}",
		server.requests()
	);

	// available_at を過ぎてから先読みの先のチャンクを読むと、新しい URL に替わっている
	let limit = UNIX_EPOCH + Duration::from_secs(available_at as u64);
	while SystemTime::now() < limit + Duration::from_millis(200) {
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	stream.seek(SeekFrom::Start(3000)).await.unwrap();
	let mut out = vec![0u8; 100];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[3000..3100]);
	let requests = server.requests();
	let last = requests.last().unwrap();
	assert_eq!(last.path, "/b", "差し替えていない: {requests:?}");
	assert_eq!(last.range, Some((3000, 3999)));
	assert!(last.at >= limit);
	assert_eq!(refresher.calls(), 1, "差し替えで取り直しを重ねない");
}

/// 取り直した取得先を預けている間は、確認の間隔を過ぎても期限前の取り直しを重ねず、
/// 時刻が来たら差し替えた URL の期限で判定すること (預けた取得先を上書きし続けて差し替えが起きない不具合の再発防止)。
#[tokio::test]
async fn early_refresh_is_not_repeated_while_source_is_pending() {
	let bytes = data(4000);
	let server = RangeServer::start(bytes.clone()).await;
	let available_at = now() + 2;
	let mut fresh = resolved_available(server.url("/b"), 4000, Some(available_at));
	fresh.expires_at = Some(now() + 100_000);
	let refresher = FakeRefresher::new(Some(fresh));
	let mut stream = open(
		resolved(server.url("/a"), 4000, Some(now() + 10)),
		Arc::clone(&refresher),
		ChunkConfig {
			expiry_recheck_interval: Duration::ZERO,
			..config(1000)
		},
	);
	// 1 つ目のチャンクで取り直して預け、2 つ目のチャンクは預けたまま今の URL で読む
	let mut head = vec![0u8; 1500];
	stream.read_exact(&mut head).await.unwrap();
	assert_eq!(head, bytes[..1500]);
	assert_eq!(refresher.calls(), 1, "預けている間に取り直した");

	// 時刻が来たら差し替え、新しい URL の期限には余裕があるため取り直さない
	let limit = UNIX_EPOCH + Duration::from_secs(available_at as u64);
	while SystemTime::now() < limit + Duration::from_millis(200) {
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	stream.seek(SeekFrom::Start(3000)).await.unwrap();
	let mut tail = vec![0u8; 100];
	stream.read_exact(&mut tail).await.unwrap();
	assert_eq!(tail, bytes[3000..3100]);
	let requests = server.requests();
	assert_eq!(
		requests.last().unwrap().path,
		"/b",
		"差し替えていない: {requests:?}"
	);
	assert_eq!(refresher.calls(), 1, "差し替えた後に取り直した");
}

/// 恒久的な 4xx (404) は再試行せず、その場で失敗すること。
#[tokio::test]
async fn permanent_client_error_is_not_retried() {
	let server = RangeServer::start(data(2500)).await;
	server.fail_status(404, 100);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let began = Instant::now();
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Status(404))),
		"想定外のエラー: {error:?}"
	);
	assert_eq!(server.ranges(), vec![(0, 999)], "再試行した");
	assert!(
		began.elapsed() < Duration::from_millis(400),
		"再試行の待ちが入った: {:?}",
		began.elapsed()
	);
	assert!(stream.failure().get().is_some());
}

/// 5xx と 429 は一時的な失敗として再試行すること。
#[tokio::test]
async fn server_error_and_too_many_requests_are_retried() {
	for code in [503u16, 429] {
		let bytes = data(1500);
		let server = RangeServer::start(bytes.clone()).await;
		server.fail_status(code, 1);
		let mut stream = open(
			resolved(server.url("/a"), 1500, None),
			FakeRefresher::new(None),
			config(1000),
		);
		let mut out = Vec::new();
		stream.read_to_end(&mut out).await.unwrap();
		assert_eq!(out, bytes, "{code}");
		let ranges = server.ranges();
		assert_eq!(&ranges[..2], &[(0, 999), (0, 999)], "{code}: {ranges:?}");
	}
}

/// 先読みが恒久的な失敗で終わっていたら、読み手が達しても取り直さずに失敗すること。
#[tokio::test]
async fn permanently_failed_prefetch_is_not_fetched_again() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	server.fail_status(410, 1);
	let mut out = vec![0u8; 590];
	stream.read_exact(&mut out).await.unwrap();
	let prefetched = wait_until(Duration::from_secs(3), || {
		server.ranges().contains(&(1000, 1999))
	})
	.await;
	assert!(prefetched, "先読みしていない: {:?}", server.ranges());
	tokio::time::sleep(Duration::from_millis(300)).await;

	let mut rest = Vec::new();
	let error = stream.read_to_end(&mut rest).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Status(410))),
		"想定外のエラー: {error:?}"
	);
	let fetched = server
		.ranges()
		.iter()
		.filter(|range| **range == (1000, 1999))
		.count();
	assert_eq!(fetched, 1, "取り直した: {:?}", server.ranges());
}

/// 取り消すと、応答を待っている取得がすぐに終わり、失敗として記録しないこと。
#[tokio::test]
async fn cancel_interrupts_pending_fetch() {
	let server = RangeServer::start(data(2500)).await;
	server.set_delay(Duration::from_secs(30));
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let cancel = request.cancel_handle();
	let failure = request.failure();
	let mut stream = request.into_stream();
	let reader = tokio::spawn(async move {
		let mut out = vec![0u8; 10];
		stream.read_exact(&mut out).await.map(|_| ())
	});
	let requested = wait_until(Duration::from_secs(3), || !server.requests().is_empty()).await;
	assert!(requested, "取得が始まらない");
	let began = Instant::now();
	cancel.cancel();
	let result = tokio::time::timeout(Duration::from_secs(3), reader)
		.await
		.expect("取り消しても取得が終わらない")
		.unwrap();
	assert!(began.elapsed() < Duration::from_secs(1));
	let error = result.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Cancelled)),
		"想定外のエラー: {error:?}"
	);
	assert!(failure.get().is_none(), "取り消しを失敗として記録した");
	assert!(cancel.is_cancelled());
}

/// 取り消すと `available_at` の待ちも打ち切り、取得を始めないこと。
#[tokio::test]
async fn cancel_interrupts_available_wait() {
	let server = RangeServer::start(data(2500)).await;
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved_available(server.url("/a"), 2500, Some(now() + 30)),
		FakeRefresher::new(None),
		config(1000),
	);
	let cancel = request.cancel_handle();
	let mut stream = request.into_stream();
	let reader = tokio::spawn(async move {
		let mut out = vec![0u8; 10];
		stream.read_exact(&mut out).await.map(|_| ())
	});
	tokio::time::sleep(Duration::from_millis(200)).await;
	cancel.cancel();
	let result = tokio::time::timeout(Duration::from_secs(3), reader)
		.await
		.expect("取り消しても待ちが終わらない")
		.unwrap();
	assert!(matches!(
		result.as_ref().map_err(chunk_error),
		Err(Some(ChunkError::Cancelled))
	));
	assert!(server.requests().is_empty(), "取り消した後に取得した");
}

/// 取り消した後の読み取りは、バッファに無い位置で新しい取得を始めずに失敗すること。
#[tokio::test]
async fn read_after_cancel_does_not_fetch() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(server.url("/a"), 3000, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let cancel = request.cancel_handle();
	let mut stream = request.into_stream();
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	cancel.cancel();
	let before = server.requests().len();
	stream.seek(SeekFrom::Start(2500)).await.unwrap();
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(matches!(chunk_error(&error), Some(ChunkError::Cancelled)));
	// 取得は読み取りの中でだけ始まるため、失敗した読み取りの直後に取得中が無ければ、後から取得しない
	assert_eq!(stream.in_flight(), None, "取り消した後に取得を始めた");
	assert_eq!(server.requests().len(), before, "取り消した後に取得した");
}

#[test]
fn transient_classification() {
	assert!(ChunkError::Request("reset".to_owned()).is_transient());
	assert!(ChunkError::Timeout.is_transient());
	assert!(ChunkError::Status(500).is_transient());
	assert!(ChunkError::Status(503).is_transient());
	assert!(ChunkError::Status(429).is_transient());
	for code in [404u16, 410, 416, 400, 200] {
		assert!(!ChunkError::Status(code).is_transient(), "{code}");
	}
	assert!(!ChunkError::Forbidden.is_transient());
	assert!(ChunkError::Forbidden.is_recoverable());
	assert!(!ChunkError::Refresh(ResolveError::Timeout).is_transient());
	assert!(!ChunkError::FilesizeChanged { old: 1, new: 2 }.is_transient());
	assert!(!ChunkError::Length {
		got: 1,
		expected: 2
	}
	.is_recoverable());
	assert!(!ChunkError::Cancelled.is_recoverable());
}

/// 206 の応答が要求と違う位置の範囲 (正しい `Content-Range` 付き) を返したら、受け取らずに失敗すること。
///
/// - `Content-Length` は要求の大きさと同じため、長さだけを確かめる実装は違う位置のバイトを流す
/// - バイト位置が使えないため再試行しない
#[tokio::test]
async fn shifted_content_range_is_rejected() {
	let server = RangeServer::start(data(2500)).await;
	server.set_range_shift(100);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	stream.seek(SeekFrom::Start(1000)).await.unwrap();
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::ContentRange("range"))),
		"想定外のエラー: {error:?}"
	);
	assert_eq!(server.ranges(), vec![(1000, 1999)], "再試行した");
	assert!(stream.failure().get().is_some());
}

/// 206 の応答に `Content-Range` が無ければ失敗すること。
#[tokio::test]
async fn missing_content_range_is_rejected() {
	let server = RangeServer::start(data(2500)).await;
	server.set_omit_content_range(true);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(
			chunk_error(&error),
			Some(ChunkError::ContentRange("missing"))
		),
		"想定外のエラー: {error:?}"
	);
}

/// `Content-Range` の全長が解決結果の全長と違えば失敗し、`*` (不明) なら受け付けること。
#[tokio::test]
async fn content_range_total_is_checked_when_known() {
	let server = RangeServer::start(data(2500)).await;
	server.set_reported_total(Some("2600"));
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	let error = stream.read_exact(&mut out).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::ContentRange("total"))),
		"想定外のエラー: {error:?}"
	);

	let unknown = RangeServer::start(data(2500)).await;
	unknown.set_reported_total(Some("*"));
	let mut stream = open(
		resolved(unknown.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = Vec::new();
	stream.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, data(2500));
}

/// 範囲の不一致は恒久的な失敗として扱うこと。
#[test]
fn content_range_mismatch_is_not_transient() {
	assert!(!ChunkError::ContentRange("range").is_transient());
	assert!(!ChunkError::ContentRange("range").is_recoverable());
}

/// `available_at` を扱わない取得先向けの設定は、取り直しの上限から待ちの分を外すこと。
#[test]
fn without_available_wait_drops_wait_from_refresh_timeout() {
	let trimmed = ChunkConfig {
		refresh_timeout: Duration::from_secs(80),
		available_wait_max: Duration::from_secs(60),
		..config(1000)
	}
	.without_available_wait();
	assert_eq!(trimmed.refresh_timeout, Duration::from_secs(20));
	assert_eq!(trimmed.available_wait_max, Duration::ZERO);
	// 待ちの上限以下の取り直しの上限は、0 にせずそのまま使う
	let kept = ChunkConfig {
		refresh_timeout: Duration::from_secs(5),
		available_wait_max: Duration::from_secs(60),
		..config(1000)
	}
	.without_available_wait();
	assert_eq!(kept.refresh_timeout, Duration::from_secs(5));
}

/// 再試行の前の待ちは 0.5 秒から倍ずつ延び、上限で止まること。
#[test]
fn retry_delay_doubles_up_to_cap() {
	assert_eq!(retry_delay(0), Duration::from_millis(500));
	assert_eq!(retry_delay(1), Duration::from_secs(1));
	assert_eq!(retry_delay(2), Duration::from_secs(2));
	assert_eq!(retry_delay(3), Duration::from_secs(4));
	assert_eq!(retry_delay(4), Duration::from_secs(4));
	assert_eq!(retry_delay(u32::MAX), Duration::from_secs(4));
}

/// 一時的な失敗が続くと、再試行の間隔が延びること。
#[tokio::test]
async fn retries_wait_longer_each_time() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_disconnect(2);
	let mut stream = open(
		resolved(server.url("/a"), 2500, None),
		FakeRefresher::new(None),
		config(1000),
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[..10]);
	let times = server.request_times();
	assert!(times.len() >= 3, "{times:?}");
	let first_gap = times[1].duration_since(times[0]).unwrap();
	let second_gap = times[2].duration_since(times[1]).unwrap();
	// 時計の粗さの分の余裕を取る
	assert!(
		first_gap >= Duration::from_millis(450),
		"1 回目の待ち: {first_gap:?}"
	);
	assert!(
		second_gap >= Duration::from_millis(950),
		"2 回目の待ちが延びていない: {second_gap:?}"
	);
}

/// 取り直しを始めた後に応答しない `UrlRefresher`。取り直しの future が捨てられたことを記録する。
struct HangingRefresher {
	started: AtomicU32,
	dropped: Arc<AtomicBool>,
}

/// 捨てられたときに印を立てる。
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
	fn drop(&mut self) {
		self.0.store(true, Ordering::SeqCst);
	}
}

#[async_trait]
impl UrlRefresher for HangingRefresher {
	async fn refresh(&self, _: &TrackKey, _: &str) -> Result<ResolvedStream, ResolveError> {
		let _flag = DropFlag(Arc::clone(&self.dropped));
		self.started.fetch_add(1, Ordering::SeqCst);
		std::future::pending::<()>().await;
		Err(ResolveError::Unavailable)
	}
}

/// 先読みが始めた期限前の取り直しは読み手を待たせず、取り消しで打ち切られること。
#[tokio::test]
async fn cancel_stops_background_refresh() {
	let bytes = data(3000);
	let server = RangeServer::start(bytes.clone()).await;
	let refresher = Arc::new(HangingRefresher {
		started: AtomicU32::new(0),
		dropped: Arc::new(AtomicBool::new(false)),
	});
	let request = ChunkedRequest::new(
		http_client::new_client(),
		resolved(server.url("/a"), 3000, Some(now() + 10)),
		Arc::clone(&refresher) as Arc<dyn UrlRefresher>,
		ChunkConfig {
			refresh_timeout: Duration::from_secs(60),
			..config(1000)
		},
	);
	let cancel = request.cancel_handle();
	let mut stream = request.into_stream();
	let mut out = vec![0u8; 600];
	stream.read_exact(&mut out).await.unwrap();
	let started = wait_until(Duration::from_secs(3), || {
		refresher.started.load(Ordering::SeqCst) == 1
	})
	.await;
	assert!(started, "先読みで取り直しが始まらない");
	// 取り直しが応答しなくても、読み手は先読みの結果で読み進める
	let mut more = vec![0u8; 900];
	stream.read_exact(&mut more).await.unwrap();
	assert_eq!(&more[..], &bytes[600..1500]);
	assert!(!refresher.dropped.load(Ordering::SeqCst));
	cancel.cancel();
	let stopped = wait_until(Duration::from_secs(1), || {
		refresher.dropped.load(Ordering::SeqCst)
	})
	.await;
	assert!(stopped, "取り消しても取り直しが続いている");
}

/// `(1000, 1999)` の範囲を要求した回数。
fn second_chunk_fetches(server: &RangeServer) -> usize {
	server
		.ranges()
		.iter()
		.filter(|range| **range == (1000, 1999))
		.count()
}

/// 先読みが失敗したら、読み手がそのチャンクに達する前に取り直すこと。
#[tokio::test]
async fn failed_prefetch_is_restarted_before_reader_reaches_it() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	server.fail_disconnect(1);
	let mut out = vec![0u8; 590];
	stream.read_exact(&mut out).await.unwrap();
	// バッファから少しずつ読み、先読みの失敗が見つかって取り直されるのを待つ
	let mut pos = 600;
	let began = Instant::now();
	while second_chunk_fetches(&server) < 2 {
		assert!(pos < 999, "読み手がバッファの終わりに着いた");
		assert!(
			began.elapsed() < Duration::from_secs(5),
			"取り直さない: {:?}",
			server.ranges()
		);
		let mut one = [0u8; 1];
		stream.read_exact(&mut one).await.unwrap();
		assert_eq!(one[0], bytes[pos]);
		pos += 1;
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	let mut rest = Vec::new();
	stream.read_to_end(&mut rest).await.unwrap();
	assert_eq!(rest, bytes[pos..]);
	assert_eq!(second_chunk_fetches(&server), 2, "{:?}", server.ranges());
}

/// 読み手が達する前の取り直しは `PREFETCH_RESTART_MAX` 回までで、その後は読み手が達したときの 1 回だけ取り直すこと。
#[tokio::test]
async fn failed_prefetch_restarts_are_bounded() {
	let bytes = data(2000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 2000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			attempts: 1,
			..config(1000)
		},
	);
	let mut out = vec![0u8; 10];
	stream.read_exact(&mut out).await.unwrap();
	let restarts = PREFETCH_RESTART_MAX as usize;
	// 先読み、読み手が達する前の取り直し、読み手が達したときの取り直しをすべて失敗させる
	server.fail_disconnect(PREFETCH_RESTART_MAX + 2);
	let mut out = vec![0u8; 590];
	stream.read_exact(&mut out).await.unwrap();
	let mut pos = 600;
	let began = Instant::now();
	while second_chunk_fetches(&server) < 1 + restarts {
		assert!(pos < 999, "読み手がバッファの終わりに着いた");
		assert!(
			began.elapsed() < Duration::from_secs(10),
			"取り直さない: {:?}",
			server.ranges()
		);
		let mut one = [0u8; 1];
		stream.read_exact(&mut one).await.unwrap();
		pos += 1;
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	let mut rest = Vec::new();
	let error = stream.read_to_end(&mut rest).await.unwrap_err();
	assert!(
		matches!(chunk_error(&error), Some(ChunkError::Request(_))),
		"想定外のエラー: {error:?}"
	);
	assert_eq!(rest, bytes[pos..1000]);
	assert_eq!(
		second_chunk_fetches(&server),
		restarts + 2,
		"{:?}",
		server.ranges()
	);
	assert!(stream.failure().get().is_some(), "失敗が記録されていない");
}

/// シークの先が境界の後半なら、読み手が待つ取得の終わりを位置の先まで延ばすこと (開始は境界のまま)。
#[tokio::test]
async fn seek_to_late_half_extends_blocking_fetch() {
	let bytes = data(10_000);
	let server = RangeServer::start(bytes.clone()).await;
	let mut stream = open(
		resolved(server.url("/a"), 10_000, None),
		FakeRefresher::new(None),
		ChunkConfig {
			initial_chunk_size: 250,
			..config(1000)
		},
	);
	stream.seek(SeekFrom::Start(5700)).await.unwrap();
	let mut out = vec![0u8; 100];
	stream.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[5700..5800]);
	// 境界 5500 から、位置 5700 の先へ取得量の半分 (125) まで
	assert_eq!(server.ranges().first(), Some(&(5500, 5824)));
	let mut rest = Vec::new();
	stream.read_to_end(&mut rest).await.unwrap();
	assert_eq!(rest, bytes[5800..]);
}

/// 試験の最初のチャンクの設定 (読み手が待つ取得は 250 バイト)。
fn first_chunk_config() -> ChunkConfig {
	ChunkConfig {
		initial_chunk_size: 250,
		..config(1000)
	}
}

/// 範囲の要求を数える。
fn count_range(server: &RangeServer, range: (u64, u64)) -> usize {
	server.ranges().iter().filter(|r| **r == range).count()
}

/// 預けた最初のチャンクの取得が終わっていれば、最初の取得は要求せずにその結果を使うこと。
#[tokio::test]
async fn first_chunk_replaces_first_request() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	assert_eq!(first.end(), 250);
	let fetched = wait_until(Duration::from_secs(3), || server.ranges() == vec![(0, 249)]).await;
	assert!(
		fetched,
		"最初のチャンクを取っていない: {:?}",
		server.ranges()
	);
	let mut input = ChunkedRequest::new(
		client,
		stream,
		FakeRefresher::new(None),
		first_chunk_config(),
	)
	.with_first_chunk(Some(first))
	.into_stream();
	let mut out = Vec::new();
	input.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	assert_eq!(count_range(&server, (0, 249)), 1, "{:?}", server.ranges());
	assert_eq!(server.ranges()[1], (250, 1249));
}

/// 預けた最初のチャンクを取得中なら、同じ範囲を重ねて要求せずに終わりを待つこと。
#[tokio::test]
async fn first_chunk_in_flight_is_awaited() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.set_delay(Duration::from_millis(300));
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	let mut input = ChunkedRequest::new(
		client,
		stream,
		FakeRefresher::new(None),
		first_chunk_config(),
	)
	.with_first_chunk(Some(first))
	.into_stream();
	let mut out = vec![0u8; 10];
	input.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[..10]);
	// 半分より前のため先読みはまだ無い。要求は預けた取得の 1 回だけ
	assert_eq!(server.ranges(), vec![(0, 249)]);
}

/// 範囲の違う預けは使わず、入力の範囲で要求すること。
#[tokio::test]
async fn first_chunk_with_other_range_is_not_used() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	let mut input = ChunkedRequest::new(
		client,
		stream,
		FakeRefresher::new(None),
		ChunkConfig {
			initial_chunk_size: 500,
			..config(1000)
		},
	)
	.with_first_chunk(Some(first))
	.into_stream();
	let mut out = vec![0u8; 10];
	input.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[..10]);
	assert_eq!(count_range(&server, (0, 499)), 1, "{:?}", server.ranges());
}

/// 預けた最初のチャンクの取得が 403 なら、入力の手順で URL を取り直して同じ範囲を取ること。
#[tokio::test]
async fn forbidden_first_chunk_refreshes_and_retries() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_forbidden(1);
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	let refresher = FakeRefresher::new(Some(resolved(server.url("/b"), 2500, Some(now() + 3600))));
	let mut input = ChunkedRequest::new(
		client,
		stream,
		Arc::clone(&refresher) as Arc<dyn UrlRefresher>,
		first_chunk_config(),
	)
	.with_first_chunk(Some(first))
	.into_stream();
	let mut out = Vec::new();
	input.read_to_end(&mut out).await.unwrap();
	assert_eq!(out, bytes);
	assert_eq!(refresher.calls(), 1);
	let requests = server.requests();
	assert_eq!(requests[0].path, "/a");
	assert_eq!(requests[0].range, Some((0, 249)));
	assert_eq!(requests[1].path, "/b");
	assert_eq!(requests[1].range, Some((0, 249)));
}

/// 預けた最初のチャンクの取得が一時的に失敗していても、再試行の間隔を置かずにすぐ取ること。
#[tokio::test]
async fn failed_first_chunk_is_fetched_again_at_once() {
	let bytes = data(2500);
	let server = RangeServer::start(bytes.clone()).await;
	server.fail_status(500, 1);
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	assert!(wait_until(Duration::from_secs(3), || server.ranges() == vec![(0, 249)]).await);
	let mut input = ChunkedRequest::new(
		client,
		stream,
		FakeRefresher::new(None),
		first_chunk_config(),
	)
	.with_first_chunk(Some(first))
	.into_stream();
	let began = Instant::now();
	let mut out = vec![0u8; 10];
	input.read_exact(&mut out).await.unwrap();
	assert_eq!(out, bytes[..10]);
	assert!(
		began.elapsed() < retry_delay(0),
		"再試行の間隔を置いた: {:?}",
		began.elapsed()
	);
}

/// 形式の判別が曲の末尾を取りに行かず、預けた最初のチャンクだけで最初のパケットを読めること。
///
/// - 末尾にあるタグを探す読み手が登録されていると、判別の前に末尾のチャンクを取り、開始が 1 往復分遅れる
#[tokio::test]
async fn opening_a_track_does_not_fetch_its_end() {
	const CHUNK: u64 = 32 * 1024;
	let bytes = wav::sine_wav(3.0);
	let size = bytes.len() as u64;
	assert!(size > CHUNK * 10);
	let server = RangeServer::start(bytes).await;
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), size, None);
	let first = FirstChunk::spawn(&client, &stream, &config(CHUNK)).unwrap();
	let input: Input = ChunkedRequest::new(client, stream, FakeRefresher::new(None), config(CHUNK))
		.with_first_chunk(Some(first))
		.into();
	let playable = input
		.make_playable_async(get_codec_registry(), get_probe())
		.await
		.unwrap();
	let Input::Live(LiveInput::Parsed(mut parsed), _) = playable else {
		panic!("解析済みの入力にならなかった");
	};
	let packet = tokio::task::spawn_blocking(move || parsed.format_reader.next_packet())
		.await
		.unwrap()
		.unwrap();
	assert!(packet.is_some());
	let ranges = server.ranges();
	assert_eq!(count_range(&server, (0, CHUNK - 1)), 1, "{ranges:?}");
	assert!(
		ranges.iter().all(|(start, _)| *start < CHUNK * 3),
		"離れた位置を取った: {ranges:?}"
	);
}

/// 預かりは曲と URL の両方が合うときだけ、1 回だけ返すこと。
#[tokio::test]
async fn first_chunks_take_matches_key_and_url() {
	let server = RangeServer::start(data(2500)).await;
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first_chunks = Arc::new(FirstChunks::default());
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	first_chunks.store(stream.key.clone(), stream.url.clone(), first);
	assert_eq!(first_chunks.len(), 1);
	assert!(first_chunks
		.take(&stream.key, &server.url("/other"))
		.is_none());
	assert!(first_chunks
		.take(&TrackKey("other".to_owned()), &stream.url)
		.is_none());
	assert!(first_chunks.take(&stream.key, &stream.url).is_some());
	assert!(first_chunks.take(&stream.key, &stream.url).is_none());
	assert!(first_chunks.is_empty());
}

/// 件数の上限を超えたら古い預けから捨てること。
#[tokio::test]
async fn first_chunks_keep_at_most_max() {
	let server = RangeServer::start(data(2500)).await;
	let client = http_client::new_client();
	let first_chunks = Arc::new(FirstChunks::with_limits(Duration::from_secs(30), 2));
	let keys: Vec<TrackKey> = ["a", "b", "c"]
		.iter()
		.map(|key| TrackKey((*key).to_owned()))
		.collect();
	let url = server.url("/a");
	for key in &keys {
		let mut stream = resolved(url.clone(), 2500, None);
		stream.key = key.clone();
		let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
		first_chunks.store(key.clone(), url.clone(), first);
	}
	assert_eq!(first_chunks.len(), 2);
	assert!(
		first_chunks.take(&keys[0], &url).is_none(),
		"古い預けが残った"
	);
	assert!(first_chunks.take(&keys[2], &url).is_some());
}

/// 使われなかった預けは期限の後に捨てられること。
#[tokio::test]
async fn first_chunks_drop_unused_after_ttl() {
	let server = RangeServer::start(data(2500)).await;
	let client = http_client::new_client();
	let stream = resolved(server.url("/a"), 2500, None);
	let first_chunks = Arc::new(FirstChunks::with_limits(Duration::from_millis(200), 8));
	let first = FirstChunk::spawn(&client, &stream, &first_chunk_config()).unwrap();
	first_chunks.store(stream.key.clone(), stream.url.clone(), first);
	assert_eq!(first_chunks.len(), 1);
	let dropped = wait_until(Duration::from_secs(3), || first_chunks.is_empty()).await;
	assert!(dropped, "期限を過ぎた預けが残っている");
}

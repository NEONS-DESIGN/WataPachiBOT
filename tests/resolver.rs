//! Resolver (CachedResolver) の試験。偽の WorkerClient と StreamLength を使い、ネットワークは使わない。

#[path = "support/fake_worker_client.rs"]
mod fake_worker_client;
#[path = "support/http_client.rs"]
mod http_client;
#[path = "support/range_server.rs"]
mod range_server;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use twilight_model::id::Id;
use watapachi_bot::config::{
	CacheConfig, DbConfig, DirectConfig, NiconicoConfig, PlaybackConfig, SoundCloudConfig,
};
use watapachi_bot::db::Database;
use watapachi_bot::domain::{
	is_video_id, AttachmentParts, AttachmentRef, ChannelId, Priority, ResolveError,
	ResolveErrorCode, TrackKey,
};
use watapachi_bot::gateway::attachments::{AttachmentSource, HistoryAccess};
use watapachi_bot::net::guard::{guarded_client, is_blocked_ip, AddressFilter};
use watapachi_bot::resolver::cached::{
	available_wait, normalize_query, parse_content_range_total, provisional_soundcloud_title,
	CachedResolver, HttpStreamLength, StreamLength,
};
use watapachi_bot::resolver::direct::DirectResolver;
use watapachi_bot::resolver::niconico::NiconicoResolver;
use watapachi_bot::resolver::protocol::WorkerRequest;
use watapachi_bot::resolver::routing::RoutingResolver;
use watapachi_bot::resolver::soundcloud::SoundCloudResolver;
use watapachi_bot::resolver::Resolver;

use fake_worker_client::{FakeLength, FakeWorkerClient};
use range_server::RangeServer;

/// 試験の一式。TempDir は DB ファイルのために保持する。
struct Fixture {
	resolver: CachedResolver,
	client: Arc<FakeWorkerClient>,
	length: Arc<FakeLength>,
	_db: Database,
	_dir: TempDir,
}

/// SoundCloud の仮の題名に使う文面。
const LOADING_TITLE_FOR_TEST: &str = "Loading title";

fn now() -> i64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap()
		.as_secs() as i64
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

fn fixture(replies: Vec<Result<Value, ResolveError>>) -> Fixture {
	fixture_with(replies, playback())
}

/// `[playback]` の設定を指定して一式を作る。
fn fixture_with(replies: Vec<Result<Value, ResolveError>>, playback: PlaybackConfig) -> Fixture {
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
	let client = Arc::new(FakeWorkerClient::new(replies));
	let length = Arc::new(FakeLength::new(777));
	let resolver = CachedResolver::new(
		client.clone(),
		db.handles.clone(),
		length.clone(),
		cache_config(),
		playback,
		LOADING_TITLE_FOR_TEST.to_owned(),
	);
	Fixture {
		resolver,
		client,
		length,
		_db: db,
		_dir: dir,
	}
}

/// resolve の成功応答。`filesize` が None なら項目ごと省く。
fn resolve_reply(expires_in: i64, filesize: Option<u64>) -> Result<Value, ResolveError> {
	let mut v = json!({
		"id": "abc", "title": "song", "duration": 120, "url": "https://example.test/a",
		"http_headers": {"User-Agent": "x"}, "format_id": "251", "expires_at": now() + expires_in,
		"protocol": "https", "is_live": false
	});
	if let Some(size) = filesize {
		v["filesize"] = json!(size);
	}
	Ok(v)
}

fn vid() -> TrackKey {
	TrackKey("abcdefghijk".to_string())
}

/// 同時の解決を重ねる試験で、偽のワーカーが応答を返すまでの待ち。
const OVERLAP: Duration = Duration::from_millis(300);
/// 2 つ目の解決を始めるまでの待ち (1 つ目が処理中になってから合流させる)。
const JOIN_AFTER: Duration = Duration::from_millis(50);

/// 切り離したキャッシュの保存を待つ上限。
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// 保存の終わりを確かめる間隔。
const SETTLE_POLL: Duration = Duration::from_millis(1);

/// 切り離したキャッシュの保存 (tokio::spawn したタスク) がすべて終わるまで待つ。
///
/// - CachedResolver はミスのときの保存を待たずに返すため、次の呼び出しがキャッシュに当たることを
///   確かめる前に呼ぶ
/// - 試験のランタイムで生きているタスクが 0 になるまで待つ (試験の本体は数に入らない)
async fn settle() {
	let metrics = tokio::runtime::Handle::current().metrics();
	tokio::time::timeout(SETTLE_LIMIT, async {
		while metrics.num_alive_tasks() > 0 {
			tokio::time::sleep(SETTLE_POLL).await;
		}
	})
	.await
	.expect("キャッシュの保存が上限内に終わること");
}

#[test]
fn normalize_query_applies_nfkc_and_lowercase() {
	assert_eq!(normalize_query("ＹＯＡＳＯＢＩ"), "yoasobi");
	assert_eq!(normalize_query("Ｈello ＷＯrld"), "hello world");
	// 全角の空白・連なった空白・前後の空白は 1 つの空白にまとめる
	assert_eq!(normalize_query("  Hello\u{3000}  World \t"), "hello world");
}

#[test]
fn content_range_total_is_parsed() {
	assert_eq!(parse_content_range_total("bytes 0-0/12345"), Some(12345));
	assert_eq!(parse_content_range_total("bytes 0-0/*"), None);
	assert_eq!(parse_content_range_total("garbage"), None);
}

#[tokio::test]
async fn second_resolve_uses_cache() {
	let f = fixture(vec![resolve_reply(3600, Some(1000))]);
	let a = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	settle().await;
	let b = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 1);
	assert_eq!(a.url, b.url);
	assert_eq!(b.filesize, 1000);
	assert_eq!(b.title, "song");
}

/// 同じ曲を同時に解決すると、ワーカーへの要求は 1 回にまとまり、両方に同じ結果が返ること。
#[tokio::test]
async fn concurrent_resolves_share_one_request() {
	let f = fixture(vec![resolve_reply(3600, Some(1000))]);
	f.client.set_delay(OVERLAP);
	let key = vid();
	let (a, b) = tokio::join!(f.resolver.resolve(&key, Priority::Interactive), async {
		tokio::time::sleep(JOIN_AFTER).await;
		f.resolver.resolve(&key, Priority::Interactive).await
	});
	assert_eq!(f.client.requests().len(), 1);
	assert_eq!(a.unwrap().url, b.unwrap().url);
}

/// 先読みの解決には、利用者が待つ解決が合流せず自分で解決すること。逆は合流すること。
#[tokio::test]
async fn interactive_does_not_join_running_prefetch() {
	let f = fixture(vec![
		resolve_reply(3600, Some(1000)),
		resolve_reply(3600, Some(1000)),
	]);
	f.client.set_delay(OVERLAP);
	let key = vid();
	let (a, b) = tokio::join!(f.resolver.resolve(&key, Priority::Prefetch), async {
		tokio::time::sleep(JOIN_AFTER).await;
		f.resolver.resolve(&key, Priority::Interactive).await
	});
	assert!(a.is_ok() && b.is_ok());
	assert_eq!(
		f.client.requests().len(),
		2,
		"利用者の解決は先読みを待たない"
	);

	let g = fixture(vec![resolve_reply(3600, Some(1000))]);
	g.client.set_delay(OVERLAP);
	let (a, b) = tokio::join!(g.resolver.resolve(&key, Priority::Interactive), async {
		tokio::time::sleep(JOIN_AFTER).await;
		g.resolver.resolve(&key, Priority::Prefetch).await
	});
	assert!(a.is_ok() && b.is_ok());
	assert_eq!(
		g.client.requests().len(),
		1,
		"先読みは利用者の解決に合流する"
	);
}

/// ワーカーで実行中の先読みには、利用者が待つ解決も合流すること。まとめる解決は印つきで送ること。
#[tokio::test]
async fn interactive_joins_a_prefetch_running_on_a_worker() {
	let f = fixture(vec![resolve_reply(3600, Some(1000))]);
	f.client.set_delay(OVERLAP);
	f.client.set_marks_dispatch(true);
	let key = vid();
	let (a, b) = tokio::join!(f.resolver.resolve(&key, Priority::Prefetch), async {
		tokio::time::sleep(JOIN_AFTER).await;
		f.resolver.resolve(&key, Priority::Interactive).await
	});
	assert_eq!(a.unwrap().url, b.unwrap().url);
	assert_eq!(f.client.requests().len(), 1, "実行中の先読みを待つ");
	assert_eq!(f.client.tracked(), 1);
	// 取り直し (refresh) はまとめないため、印を付けない
	f.client.set_delay(Duration::ZERO);
	let _ = f.resolver.refresh(&key, None).await;
	assert_eq!(f.client.tracked(), 1);
}

/// 温め (`warm_idle`) は、振り分け役からワーカーの窓口まで届くこと。
#[tokio::test]
async fn warm_idle_reaches_the_worker_client() {
	let f = fixture(vec![]);
	f.resolver.warm_idle();
	assert_eq!(f.client.warms(), 1);
}

#[tokio::test]
async fn expiring_stream_is_resolved_again() {
	// 期限まで 100 秒 < 余裕 300 秒 なので 2 回目も取り直す
	let f = fixture(vec![
		resolve_reply(100, Some(1000)),
		resolve_reply(3600, Some(1000)),
	]);
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	settle().await;
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn refresh_ignores_cache_and_passes_format_id() {
	let f = fixture(vec![
		resolve_reply(3600, Some(1000)),
		resolve_reply(3600, Some(1000)),
	]);
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	f.resolver.refresh(&vid(), Some("251")).await.unwrap();
	let requests = f.client.requests();
	assert_eq!(requests.len(), 2);
	match &requests[1] {
		WorkerRequest::Resolve { url, format_id } => {
			assert!(url.ends_with("abcdefghijk"));
			assert_eq!(format_id.as_deref(), Some("251"));
		}
		other => panic!("想定外の要求: {other:?}"),
	}
}

#[tokio::test]
async fn missing_filesize_is_filled_by_stream_length() {
	let f = fixture(vec![resolve_reply(3600, None)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.filesize, 777);
	assert_eq!(f.length.calls(), 1);
	settle().await;
	// 補完した値がキャッシュされ、2 回目は全長も取らない
	let s2 = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s2.filesize, 777);
	assert_eq!(f.length.calls(), 1);
}

/// 全長の補完の前に、`available_at` まで待つこと。
#[tokio::test]
async fn stream_length_waits_for_available_at() {
	let available_at = now() + 2;
	let mut reply = resolve_reply(3600, None).unwrap();
	reply["available_at"] = json!(available_at);
	let f = fixture(vec![Ok(reply)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.filesize, 777);
	assert_eq!(f.length.calls(), 1);
	assert!(
		f.length.last_called_ms() >= available_at * 1000,
		"available_at より前に全長を取った"
	);
}

/// `available_at` までの待ちは `available_wait_max_secs` で抑えること。
#[tokio::test]
async fn stream_length_wait_is_capped() {
	let start_ms = now() * 1000;
	let mut reply = resolve_reply(3600, None).unwrap();
	reply["available_at"] = json!(now() + 3600);
	let mut config = playback();
	config.available_wait_max_secs = 1;
	let f = fixture_with(vec![Ok(reply)], config);
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.length.calls(), 1);
	let waited_ms = f.length.last_called_ms() - start_ms;
	assert!(
		(1_000..10_000).contains(&waited_ms),
		"待ちが上限で抑えられていない: {waited_ms} ms"
	);
}

#[test]
fn available_wait_is_bounded() {
	let max = Duration::from_secs(60);
	assert_eq!(available_wait(None, 0, max), Duration::ZERO);
	assert_eq!(available_wait(Some(10), 9_000, max), Duration::from_secs(1));
	// 過ぎていれば待たない
	assert_eq!(available_wait(Some(10), 10_001, max), Duration::ZERO);
	// 上限で抑える
	assert_eq!(available_wait(Some(1_000), 0, max), max);
	assert_eq!(available_wait(Some(i64::MAX), 0, max), max);
}

#[tokio::test]
async fn present_filesize_skips_stream_length() {
	let f = fixture(vec![resolve_reply(3600, Some(1000))]);
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.length.calls(), 0);
}

#[tokio::test]
async fn search_cache_hit_skips_worker() {
	let f = fixture(vec![Ok(json!({
		"title": null,
		"entries": [{"id": "abcdefghijk", "title": "Song", "duration": 200}]
	}))]);
	let a = f
		.resolver
		.search("ＹＯＡＳＯＢＩ", Priority::Interactive)
		.await
		.unwrap();
	settle().await;
	// 正規化後に同じ語になる検索はキャッシュに当たる
	let b = f
		.resolver
		.search("yoasobi", Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 1);
	assert_eq!(a.key, b.key);
	assert_eq!(b.duration_s, Some(200));
}

#[tokio::test]
async fn empty_search_is_not_found() {
	let f = fixture(vec![Ok(json!({"title": null, "entries": []}))]);
	let err = f
		.resolver
		.search("zzz", Priority::Interactive)
		.await
		.unwrap_err();
	assert!(matches!(
		err,
		ResolveError::Worker {
			code: ResolveErrorCode::NotFound,
			..
		}
	));
}

#[tokio::test]
async fn playlist_within_ttl_skips_worker() {
	let f = fixture(vec![Ok(json!({
		"title": "list",
		"entries": [
			{"id": "aaaaaaaaaaa", "title": "A", "duration": 10},
			{"id": "bbbbbbbbbbb", "title": "B", "duration": null}
		]
	}))]);
	let a = f
		.resolver
		.flat_playlist("https://www.youtube.com/playlist?list=x", 50)
		.await
		.unwrap();
	settle().await;
	let b = f
		.resolver
		.flat_playlist("https://www.youtube.com/playlist?list=x", 50)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 1);
	assert_eq!(a.entries.len(), 2);
	assert_eq!(b.title.as_deref(), Some("list"));
	assert_eq!(b.entries[1].duration_s, None);
	// 上限はキャッシュからの返却にも効く
	let c = f
		.resolver
		.flat_playlist("https://www.youtube.com/playlist?list=x", 1)
		.await
		.unwrap();
	assert_eq!(c.entries.len(), 1);
}

#[tokio::test]
async fn worker_error_code_is_mapped() {
	let f = fixture(vec![Err(ResolveError::Worker {
		code: ResolveErrorCode::NotFound,
		message: "gone".to_string(),
	})]);
	let err = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap_err();
	assert!(matches!(
		err,
		ResolveError::Worker {
			code: ResolveErrorCode::NotFound,
			..
		}
	));
}

#[tokio::test]
async fn errors_are_not_cached() {
	let f = fixture(vec![
		Err(ResolveError::Timeout),
		resolve_reply(3600, Some(1000)),
	]);
	assert_eq!(
		f.resolver
			.resolve(&vid(), Priority::Interactive)
			.await
			.unwrap_err(),
		ResolveError::Timeout
	);
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 2);
}

fn playlist_reply(count: usize) -> Result<Value, ResolveError> {
	let entries: Vec<Value> = (0..count)
		.map(|i| json!({"id": format!("id{i:09}"), "title": format!("t{i}"), "duration": 1}))
		.collect();
	Ok(json!({"title": "list", "entries": entries}))
}

const PL: &str = "https://www.youtube.com/playlist?list=x";

#[tokio::test]
async fn small_then_large_playlist_limit_refetches() {
	// 上限 2 で 2 件を保存した後、上限 5 を求めたら取り直す
	let f = fixture(vec![playlist_reply(2), playlist_reply(5)]);
	assert_eq!(
		f.resolver.flat_playlist(PL, 2).await.unwrap().entries.len(),
		2
	);
	settle().await;
	assert_eq!(
		f.resolver.flat_playlist(PL, 5).await.unwrap().entries.len(),
		5
	);
	settle().await;
	assert_eq!(f.client.requests().len(), 2);
	// 5 件で保存し直したので、小さい上限は取り直さずに切って返す
	assert_eq!(
		f.resolver.flat_playlist(PL, 3).await.unwrap().entries.len(),
		3
	);
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn complete_short_playlist_is_served_for_larger_limit() {
	// 上限 50 に対して 3 件なら全件。上限 500 でも取り直さない
	let f = fixture(vec![playlist_reply(3)]);
	f.resolver.flat_playlist(PL, 50).await.unwrap();
	settle().await;
	assert_eq!(
		f.resolver
			.flat_playlist(PL, 500)
			.await
			.unwrap()
			.entries
			.len(),
		3
	);
	assert_eq!(f.client.requests().len(), 1);
}

#[test]
fn video_id_shape() {
	for id in ["dQw4w9WgXcQ", "a-b_c-d_e-f", "00000000000"] {
		assert!(is_video_id(id), "{id}");
	}
	for id in ["", "short", "dQw4w9WgXcQx", "dQw4w9WgXc!", "ｄQw4w9WgXcQ"] {
		assert!(!is_video_id(id), "{id}");
	}
}

#[tokio::test]
async fn bad_playlist_entry_is_skipped() {
	let f = fixture(vec![Ok(json!({
		"title": "list",
		"entries": [
			{"id": "aaaaaaaaaaa", "title": "A", "duration": 1},
			{"title": "no id"},
			{"id": 5, "title": "numeric id"},
			{"id": "short", "title": "short id"},
			{"id": "UCabcdefghijklmnopqrstuv", "title": "channel id"},
			{"id": "abc def ghi", "title": "bad chars"},
			"junk",
			{"id": "bbbbbbbbbbb", "title": "B", "duration": 2.0}
		]
	}))]);
	let list = f.resolver.flat_playlist(PL, 10).await.unwrap();
	let ids: Vec<&str> = list.entries.iter().map(|e| e.key.0.as_str()).collect();
	assert_eq!(ids, ["aaaaaaaaaaa", "bbbbbbbbbbb"]);
	settle().await;
	// 捨てた要素があるので全件とは言えず、大きい上限では取り直す
	f.resolver.flat_playlist(PL, 100).await.unwrap_err();
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn missing_expires_at_is_not_cached() {
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	reply.as_object_mut().unwrap().remove("expires_at");
	let f = fixture(vec![Ok(reply.clone()), Ok(reply)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.expires_at, None);
	settle().await;
	f.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn float_expires_at_is_accepted() {
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	let at = now() + 3600;
	reply["expires_at"] = json!(at as f64);
	reply["filesize"] = json!(1000.0);
	let f = fixture(vec![Ok(reply)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.expires_at, Some(at));
	assert_eq!(s.filesize, 1000);
	// 整数値でない浮動小数は拒否する
	let mut bad = resolve_reply(3600, Some(1000)).unwrap();
	bad["expires_at"] = json!(1.5);
	let f = fixture(vec![Ok(bad)]);
	assert!(f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.is_err());
}

#[tokio::test]
async fn missing_required_fields_are_internal_errors() {
	for key in ["format_id", "protocol", "title", "url"] {
		let mut reply = resolve_reply(3600, Some(1000)).unwrap();
		reply.as_object_mut().unwrap().remove(key);
		let f = fixture(vec![Ok(reply)]);
		let err = f
			.resolver
			.resolve(&vid(), Priority::Interactive)
			.await
			.unwrap_err();
		match err {
			ResolveError::Worker {
				code: ResolveErrorCode::Internal,
				message,
			} => {
				assert!(message.contains(key), "{key}: {message}");
			}
			other => panic!("{key}: {other:?}"),
		}
	}
	// 型が違う項目も同じ
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	reply["format_id"] = json!(251);
	let f = fixture(vec![Ok(reply)]);
	assert!(f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.is_err());
	// ライブは protocol と format_id が無くてもよい
	let mut live = resolve_reply(3600, None).unwrap();
	live["is_live"] = json!(true);
	live.as_object_mut().unwrap().remove("format_id");
	live.as_object_mut().unwrap().remove("protocol");
	let f = fixture(vec![Ok(live)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert!(s.is_live);
	assert_eq!(s.filesize, 0);
	assert_eq!(f.length.calls(), 0);
}

#[tokio::test]
async fn refresh_updates_cache() {
	let mut second = resolve_reply(3600, Some(1000)).unwrap();
	second["url"] = json!("https://example.test/new");
	let f = fixture(vec![resolve_reply(3600, Some(1000)), Ok(second)]);
	let first = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(first.url, "https://example.test/a");
	settle().await;
	f.resolver.refresh(&vid(), None).await.unwrap();
	settle().await;
	let again = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(again.url, "https://example.test/new");
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn malformed_reply_is_internal_error() {
	let f = fixture(vec![Ok(json!({"title": "no url"}))]);
	let err = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap_err();
	assert!(matches!(
		err,
		ResolveError::Worker {
			code: ResolveErrorCode::Internal,
			..
		}
	));
}

/// 全長取得のエラーの文言に URL (署名と IP を含む) が出ないことを確かめる。
fn assert_no_url(error: &ResolveError, secret: &str) {
	for text in [error.to_string(), format!("{error:?}")] {
		assert!(!text.contains(secret), "URL が含まれる: {text}");
		assert!(!text.contains("videoplayback"), "URL が含まれる: {text}");
	}
}

/// 接続できないときの全長取得のエラーに URL が出ないこと (reqwest のエラーは URL を含む)。
#[tokio::test]
async fn length_send_error_does_not_contain_url() {
	let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	let port = listener.local_addr().unwrap().port();
	drop(listener);
	let secret = "SECRETSIG123";
	let url = format!("http://127.0.0.1:{port}/videoplayback?sig={secret}&ip=192.0.2.1");
	let length =
		HttpStreamLength::new(http_client::new_client(), std::time::Duration::from_secs(5));
	let error = length.length(&url, &BTreeMap::new()).await.unwrap_err();
	assert!(matches!(
		error,
		ResolveError::Worker {
			code: ResolveErrorCode::Internal,
			..
		}
	));
	assert_no_url(&error, secret);
}

/// 500 を返すときの全長取得のエラーに URL が出ないこと。
#[tokio::test]
async fn length_server_error_does_not_contain_url() {
	let app =
		axum::Router::new().fallback(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR });
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		let _ = axum::serve(listener, app).await;
	});
	let secret = "SECRETSIG123";
	let url = format!("http://{addr}/videoplayback?sig={secret}&ip=192.0.2.1");
	let length =
		HttpStreamLength::new(http_client::new_client(), std::time::Duration::from_secs(5));
	let error = length.length(&url, &BTreeMap::new()).await.unwrap_err();
	server.abort();
	assert!(error.to_string().contains("500"), "想定外のエラー: {error}");
	assert_no_url(&error, secret);
}

#[tokio::test]
async fn resolve_parses_available_at() {
	let at = now() + 5;
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	reply["available_at"] = json!(at);
	let f = fixture(vec![Ok(reply)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.available_at, Some(at));
	// キーが無いときと null のときは None
	let f = fixture(vec![resolve_reply(3600, Some(1000))]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.available_at, None);
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	reply["available_at"] = Value::Null;
	let f = fixture(vec![Ok(reply)]);
	let s = f
		.resolver
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(s.available_at, None);
}

/// ワーカーが持ち時間で途中までにした一覧の応答。
fn truncated_playlist_reply(count: usize) -> Result<Value, ResolveError> {
	let mut reply = playlist_reply(count)?;
	reply["truncated"] = json!(true);
	Ok(reply)
}

#[tokio::test]
async fn truncated_playlist_is_not_treated_as_complete() {
	// 上限 50 に対して 3 件でも、途中までの一覧なら全件ではない。上限 50 では取り直し、3 件以下なら使う
	let f = fixture(vec![truncated_playlist_reply(3), playlist_reply(5)]);
	let first = f.resolver.flat_playlist(PL, 50).await.unwrap();
	assert_eq!(first.entries.len(), 3);
	assert!(first.truncated, "途中までの印が付いていない");
	settle().await;
	// キャッシュから返すのは求めた件数を満たすときだけなので、途中までの印は付けない
	let cached = f.resolver.flat_playlist(PL, 3).await.unwrap();
	assert_eq!(cached.entries.len(), 3);
	assert!(!cached.truncated);
	assert_eq!(f.client.requests().len(), 1);
	assert_eq!(
		f.resolver
			.flat_playlist(PL, 50)
			.await
			.unwrap()
			.entries
			.len(),
		5
	);
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn non_boolean_truncated_is_an_internal_error() {
	let f = fixture(vec![Ok(
		json!({"title": "list", "entries": [], "truncated": "yes"}),
	)]);
	let err = f.resolver.flat_playlist(PL, 10).await.unwrap_err();
	assert!(matches!(
		err,
		ResolveError::Worker {
			code: ResolveErrorCode::Internal,
			..
		}
	));
}

/// `vid()` を返す検索の応答。
fn search_reply() -> Result<Value, ResolveError> {
	Ok(json!({
		"title": null,
		"entries": [{"id": "abcdefghijk", "title": "Song", "duration": 200}]
	}))
}

/// ワーカーの失敗の応答。
fn worker_error(code: ResolveErrorCode) -> Result<Value, ResolveError> {
	Err(ResolveError::Worker {
		code,
		message: "unavailable".to_string(),
	})
}

#[tokio::test]
async fn unavailable_video_is_removed_from_the_search_cache() {
	for code in [
		ResolveErrorCode::NotFound,
		ResolveErrorCode::Private,
		ResolveErrorCode::GeoBlocked,
	] {
		let f = fixture(vec![search_reply(), worker_error(code), search_reply()]);
		f.resolver.search("q", Priority::Interactive).await.unwrap();
		settle().await;
		f.resolver
			.resolve(&vid(), Priority::Interactive)
			.await
			.unwrap_err();
		settle().await;
		// キャッシュから消えたので、同じ検索語はワーカーに検索し直させる
		f.resolver.search("q", Priority::Interactive).await.unwrap();
		assert_eq!(f.client.requests().len(), 3, "{code:?}");
		assert!(matches!(
			f.client.requests()[2],
			WorkerRequest::Search { .. }
		));
	}
}

#[tokio::test]
async fn refresh_of_unavailable_video_removes_it_from_the_search_cache() {
	let f = fixture(vec![
		search_reply(),
		worker_error(ResolveErrorCode::Private),
		search_reply(),
	]);
	f.resolver.search("q", Priority::Interactive).await.unwrap();
	settle().await;
	f.resolver.refresh(&vid(), Some("251")).await.unwrap_err();
	settle().await;
	f.resolver.search("q", Priority::Interactive).await.unwrap();
	assert_eq!(f.client.requests().len(), 3);
}

#[tokio::test]
async fn transient_failure_keeps_the_search_cache() {
	for error in [
		Err(ResolveError::Timeout),
		worker_error(ResolveErrorCode::RateLimited),
		worker_error(ResolveErrorCode::AgeRestricted),
		worker_error(ResolveErrorCode::Internal),
	] {
		let f = fixture(vec![search_reply(), error]);
		f.resolver.search("q", Priority::Interactive).await.unwrap();
		settle().await;
		f.resolver
			.resolve(&vid(), Priority::Interactive)
			.await
			.unwrap_err();
		settle().await;
		// 時間が経てば解決できうる失敗では消さず、キャッシュに当たる
		f.resolver.search("q", Priority::Interactive).await.unwrap();
		assert_eq!(f.client.requests().len(), 2);
	}
}

/// 添付の取り直しの偽物。決まった添付を返し、取り直しの回数を数える。
struct CountingAttachments {
	found: AttachmentRef,
	fetches: AtomicUsize,
}

#[async_trait]
impl AttachmentSource for CountingAttachments {
	async fn history_access(&self, _channel: ChannelId) -> HistoryAccess {
		HistoryAccess::Allowed
	}

	async fn fetch(&self, _parts: &AttachmentParts) -> Result<AttachmentRef, ResolveError> {
		self.fetches.fetch_add(1, Ordering::SeqCst);
		Ok(self.found.clone())
	}
}

/// 振り分けの試験の添付 (`discord:10/20/30`)。URL は期限の遠い CDN の形。
fn routed_attachment() -> AttachmentRef {
	AttachmentRef {
		channel: Id::new(10),
		message: Id::new(20),
		id: Id::new(30),
		filename: "a.mp3".to_owned(),
		title: None,
		content_type: Some("audio/mpeg".to_owned()),
		size: 100,
		url: format!(
			"https://cdn.discordapp.com/attachments/10/20/a.mp3?ex={:x}&is=0&hm=t",
			now() + 86_400
		),
		duration_secs: None,
	}
}

#[tokio::test]
async fn routing_sends_each_kind_to_its_resolver() {
	let _ = rustls::crypto::ring::default_provider().install_default();
	let f = fixture(vec![
		resolve_reply(3600, Some(10)),
		resolve_reply(3600, Some(10)),
		resolve_reply(3600, Some(10)),
		search_reply(),
	]);
	let mut data = vec![0u8; 500];
	data[..3].copy_from_slice(b"ID3");
	let server = RangeServer::start(data).await;
	server.set_content_type(Some("audio/mpeg"));
	let attachments = Arc::new(CountingAttachments {
		found: routed_attachment(),
		fetches: AtomicUsize::new(0),
	});
	let client = guarded_client(
		AddressFilter::new(|ip| !ip.is_loopback() && is_blocked_ip(ip)),
		DirectConfig::default().max_redirects,
	)
	.unwrap();
	// DB と一時ディレクトリは試験の終わりまで持つ
	let Fixture {
		resolver: cached,
		client: worker,
		_db: db,
		_dir,
		..
	} = f;
	let direct = DirectResolver::new(
		client,
		DirectConfig::default(),
		playback(),
		db.handles.clone(),
		attachments.clone(),
	);
	let cached = Arc::new(cached);
	// SoundCloud は無効にして、振り分けがワーカーにもネットワークにも触れずに断ることを確かめる
	let soundcloud = SoundCloudResolver::new(
		Arc::clone(&cached),
		http_client::new_client(),
		SoundCloudConfig {
			enabled: false,
			..SoundCloudConfig::default()
		},
	);
	// ニコニコ動画も無効にして、同じくワーカーに渡さずに断ることを確かめる
	let niconico = NiconicoResolver::new(
		Arc::clone(&cached),
		http_client::new_client(),
		NiconicoConfig {
			enabled: false,
			..NiconicoConfig::default()
		},
	);
	let routing = RoutingResolver::new(
		cached,
		Arc::new(direct),
		Arc::new(soundcloud),
		Arc::new(niconico),
	);

	// YouTube と Bandcamp はワーカーへ 1 件ずつ
	routing
		.resolve(&vid(), Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(worker.requests().len(), 1);
	let bandcamp = TrackKey("https://artist.bandcamp.com/track/song".to_owned());
	routing
		.resolve(&bandcamp, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(worker.requests().len(), 2);

	// 直リンクは RangeServer へ。ワーカーへの要求は増えない
	let direct_key = TrackKey(server.url("/a.mp3"));
	let stream = routing
		.resolve(&direct_key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(stream.filesize, 500);
	assert_eq!(server.requests().len(), 1);
	routing.refresh(&direct_key, Some("direct")).await.unwrap();
	assert_eq!(
		server.requests().len(),
		2,
		"直リンクの取り直しも RangeServer へ"
	);
	assert_eq!(worker.requests().len(), 2);

	// 添付は Discord の取り直し役へ。resolve はキャッシュを使い、refresh は必ず取り直す
	let attachment_key = routed_attachment().key();
	routing
		.resolve(&attachment_key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(attachments.fetches.load(Ordering::SeqCst), 1);
	routing
		.resolve(&attachment_key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(
		attachments.fetches.load(Ordering::SeqCst),
		1,
		"期限の遠い添付はキャッシュを使う"
	);
	routing
		.refresh(&attachment_key, Some("discord"))
		.await
		.unwrap();
	assert_eq!(attachments.fetches.load(Ordering::SeqCst), 2);
	watapachi_bot::audio::chunked::UrlRefresher::refresh(&routing, &attachment_key, "discord")
		.await
		.unwrap();
	assert_eq!(attachments.fetches.load(Ordering::SeqCst), 3);
	assert_eq!(worker.requests().len(), 2);

	// SoundCloud は SoundCloudResolver へ。無効の設定なので、ワーカーに渡さずに断る
	let soundcloud = TrackKey("https://soundcloud.com/forss/flickermood".to_owned());
	for result in [
		routing.resolve(&soundcloud, Priority::Interactive).await,
		routing.refresh(&soundcloud, None).await,
		watapachi_bot::audio::chunked::UrlRefresher::refresh(&routing, &soundcloud, "hls_aac_160k")
			.await,
	] {
		assert!(matches!(
			result,
			Err(ResolveError::Worker {
				code: ResolveErrorCode::SoundCloudDisabled,
				..
			})
		));
	}
	assert_eq!(worker.requests().len(), 2);

	// ニコニコ動画は NiconicoResolver へ。無効の設定なので、ワーカーに渡さずに断る
	let niconico = TrackKey("https://www.nicovideo.jp/watch/sm1405937".to_owned());
	for result in [
		routing.resolve(&niconico, Priority::Interactive).await,
		routing.refresh(&niconico, None).await,
		routing.refresh_without_index(&niconico, None).await,
		watapachi_bot::audio::chunked::UrlRefresher::refresh(
			&routing,
			&niconico,
			"audio-aac-64kbps",
		)
		.await,
	] {
		assert!(matches!(
			result,
			Err(ResolveError::Worker {
				code: ResolveErrorCode::NiconicoDisabled,
				..
			})
		));
	}
	assert_eq!(worker.requests().len(), 2);

	// YouTube の取り直しはワーカーへ、検索もワーカーへ
	routing.refresh(&vid(), Some("251")).await.unwrap();
	assert_eq!(worker.requests().len(), 3);
	routing.search("q", Priority::Interactive).await.unwrap();
	assert_eq!(worker.requests().len(), 4);
	assert_eq!(server.requests().len(), 2);

	// 温めはワーカーの窓口へ届き、要求は増えない
	routing.warm_idle();
	assert_eq!(worker.warms(), 1);
	assert_eq!(worker.requests().len(), 4);
}

const BANDCAMP_TRACK: &str = "https://jst.bandcamp.com/track/entropy";

#[tokio::test]
async fn bandcamp_is_resolved_with_its_own_url() {
	let mut reply = resolve_reply(3600, Some(1000)).unwrap();
	reply["thumbnail"] = json!("https://f4.bcbits.com/img/a.jpg");
	let f = fixture(vec![
		Ok(reply),
		Err(ResolveError::Worker {
			code: ResolveErrorCode::NotFound,
			message: "gone".to_string(),
		}),
	]);
	let key = TrackKey(BANDCAMP_TRACK.to_string());
	let stream = f
		.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(
		stream.thumbnail.as_deref(),
		Some("https://f4.bcbits.com/img/a.jpg")
	);
	let err = f.resolver.refresh(&key, None).await.unwrap_err();
	assert!(matches!(
		err,
		ResolveError::Worker {
			code: ResolveErrorCode::NotFound,
			..
		}
	));
	for request in f.client.requests() {
		match request {
			WorkerRequest::Resolve { url, .. } => assert_eq!(url, BANDCAMP_TRACK),
			other => panic!("想定外の要求: {other:?}"),
		}
	}
}

/// サムネイルが文字列でない応答でも、解決は失敗にせずサムネイルを無しにすること。
#[tokio::test]
async fn non_string_thumbnail_is_ignored() {
	for bad in [json!(123), json!({}), json!(["x"])] {
		let mut reply = resolve_reply(3600, Some(1000)).unwrap();
		reply["thumbnail"] = bad.clone();
		let f = fixture(vec![Ok(reply)]);
		let stream = f
			.resolver
			.resolve(&vid(), Priority::Interactive)
			.await
			.unwrap_or_else(|e| panic!("{bad}: {e:?}"));
		assert_eq!(stream.thumbnail, None, "{bad}");
	}
}

#[tokio::test]
async fn bandcamp_album_entries_become_track_keys() {
	let f = fixture(vec![Ok(json!({
		"title": "EP",
		"entries": [
			{"id": "1317106790", "url": BANDCAMP_TRACK, "title": "Entropy", "duration": null},
			{"id": "1", "url": "https://jst.bandcamp.com/album/ep", "title": "album"},
			{"id": "2", "url": "discord:1/2/3", "title": "attachment"},
			{"id": "3", "url": "https://example.com/a.mp3", "title": "direct"},
			{"id": "4", "title": "no url"},
			{"id": "bbbbbbbbbbb", "url": "https://example.com/a.mp3", "title": "B"}
		]
	}))]);
	let list = f
		.resolver
		.flat_playlist("https://jst.bandcamp.com/album/ep", 10)
		.await
		.unwrap();
	let keys: Vec<&str> = list.entries.iter().map(|e| e.key.0.as_str()).collect();
	assert_eq!(keys, [BANDCAMP_TRACK, "bbbbbbbbbbb"]);
	assert_eq!(list.entries[0].title, "Entropy");
}

#[test]
fn soundcloud_provisional_title_follows_the_key_shape() {
	let page = TrackKey("https://soundcloud.com/the-concept-band/world-on-fire-1".to_owned());
	let id = TrackKey("https://api-v2.soundcloud.com/tracks/1378971022".to_owned());
	assert_eq!(
		provisional_soundcloud_title(&page, LOADING_TITLE_FOR_TEST),
		"world-on-fire-1"
	);
	assert_eq!(
		provisional_soundcloud_title(&id, LOADING_TITLE_FOR_TEST),
		LOADING_TITLE_FOR_TEST
	);
}

#[tokio::test]
async fn soundcloud_playlist_entries_become_keys() {
	let f = fixture(vec![Ok(json!({
		"title": "set",
		"entries": [
			{"id": "75206121", "url": "https://soundcloud.com/the-concept-band/world-on-fire-1", "title": null, "duration": null},
			{"id": "1378971022", "url": "https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-Tok", "title": null, "duration": null},
			{"id": "5", "url": "https://soundcloud.com/a/b", "title": "Named", "duration": 3},
			{"id": "9", "url": "https://example.com/x", "title": null, "duration": null},
			{"id": "10", "title": null}
		]
	}))]);
	let list = f
		.resolver
		.flat_playlist("https://soundcloud.com/a/sets/s", 10)
		.await
		.unwrap();
	let keys: Vec<&str> = list.entries.iter().map(|e| e.key.0.as_str()).collect();
	assert_eq!(
		keys,
		[
			"https://soundcloud.com/the-concept-band/world-on-fire-1",
			"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-Tok",
			"https://soundcloud.com/a/b",
		]
	);
	assert_eq!(list.entries[0].title, "world-on-fire-1");
	assert_eq!(list.entries[1].title, LOADING_TITLE_FOR_TEST);
	assert_eq!(list.entries[2].title, "Named");
	// 曲と見なせない 2 件は捨てた数に入り、全件とは言えない一覧になる
	settle().await;
	f.resolver
		.flat_playlist("https://soundcloud.com/a/sets/s", 100)
		.await
		.unwrap_err();
	assert_eq!(f.client.requests().len(), 2);
}

/// SoundCloud の HLS の resolve の成功応答 (`filesize` と `expires_at` は None)。
fn soundcloud_hls_reply() -> Result<Value, ResolveError> {
	Ok(json!({
		"id": "1", "title": "Real Title", "duration": 32,
		"url": "https://playback.media-streaming.soundcloud.cloud/a/playlist.m3u8?expires=1",
		"http_headers": {}, "format_id": "hls_aac_160k", "expires_at": null, "filesize": null,
		"protocol": "m3u8_native", "is_live": false, "thumbnail": "https://i1.sndcdn.com/a.jpg"
	}))
}

/// 表の行数。
async fn table_rows(db: &Database, table: &'static str) -> i64 {
	db.handles
		.reader
		.read(move |c| Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?))
		.await
		.unwrap()
}

#[tokio::test]
async fn soundcloud_streams_skip_resolve_cache_but_keep_track_meta() {
	let f = fixture(vec![soundcloud_hls_reply(), soundcloud_hls_reply()]);
	let key = TrackKey("https://soundcloud.com/forss/flickermood".to_owned());
	let first = f
		.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(first.filesize, 0, "HLS は全長を補完しない");
	assert_eq!(f.length.calls(), 0);
	settle().await;
	assert_eq!(table_rows(&f._db, "resolve_cache").await, 0);
	assert_eq!(table_rows(&f._db, "track_meta").await, 1);
	// 2 回目もワーカーへ送る (resolve_cache を読まない)
	f.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 2);
	assert!(matches!(
		f.client.requests().first(),
		Some(WorkerRequest::Resolve { url, format_id: None }) if url == &key.0
	));
}

/// ニコニコ動画の resolve の成功応答 (`filesize` と `expires_at` は None)。
fn niconico_hls_reply() -> Result<Value, ResolveError> {
	Ok(json!({
		"id": "sm1405937", "title": "Nico Title", "duration": 32,
		"url": "https://delivery.domand.nicovideo.jp/a/playlist.m3u8?x=1",
		"http_headers": {}, "format_id": "audio-aac-64kbps", "expires_at": null, "filesize": null,
		"protocol": "m3u8_native", "is_live": false, "thumbnail": null,
		"hls_cookie": "domand_bid=abc"
	}))
}

#[tokio::test]
async fn niconico_entry_parsing() {
	let f = fixture(vec![Ok(json!({
		"title": "mylist",
		"entries": [
			{"id": "sm1405937", "url": "https://www.nicovideo.jp/watch/sm1405937", "title": "Nico A", "duration": 211},
			{"id": "so2", "url": "https://www.nicovideo.jp/watch/so2", "title": null, "duration": null},
			{"id": "9", "url": "https://www.nicovideo.jp/user/9", "title": "Not video", "duration": 1},
			{"id": "10", "title": null},
			{"id": "SM123456789", "title": "No url", "duration": 5}
		]
	}))]);
	let list = f
		.resolver
		.flat_playlist("https://www.nicovideo.jp/mylist/1", 10)
		.await
		.unwrap();
	let keys: Vec<&str> = list.entries.iter().map(|e| e.key.0.as_str()).collect();
	assert_eq!(
		keys,
		[
			"https://www.nicovideo.jp/watch/sm1405937",
			"https://www.nicovideo.jp/watch/so2",
			"https://www.nicovideo.jp/watch/sm123456789"
		]
	);
	assert_eq!(list.entries[0].title, "Nico A");
	assert_eq!(list.entries[0].duration_s, Some(211));
	// 動画の形でない 2 件は捨てた数に入り、全件とは言えない一覧になる
	settle().await;
	f.resolver
		.flat_playlist("https://www.nicovideo.jp/mylist/1", 100)
		.await
		.unwrap_err();
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn niconico_not_cached() {
	let f = fixture(vec![niconico_hls_reply(), niconico_hls_reply()]);
	let key = TrackKey("https://www.nicovideo.jp/watch/sm1405937".to_owned());
	let first = f
		.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(first.filesize, 0, "HLS は全長を補完しない");
	assert_eq!(f.length.calls(), 0);
	assert_eq!(
		first.hls_cookie.as_ref().map(|c| c.as_str()),
		Some("domand_bid=abc")
	);
	assert!(
		!format!("{first:?}").contains("abc"),
		"Debug に Cookie の値が出る"
	);
	settle().await;
	assert_eq!(table_rows(&f._db, "resolve_cache").await, 0);
	assert_eq!(table_rows(&f._db, "track_meta").await, 1);
	// 2 回目もワーカーへ送る (resolve_cache を読まない)
	f.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert_eq!(f.client.requests().len(), 2);
}

#[tokio::test]
async fn hls_cookie_is_none_when_worker_omits_it() {
	let f = fixture(vec![soundcloud_hls_reply()]);
	let key = TrackKey("https://soundcloud.com/forss/flickermood".to_owned());
	let stream = f
		.resolver
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	assert!(stream.hls_cookie.is_none());
}

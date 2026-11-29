//! 入力の作成から最初のパケットまでの時間の計測。通常の試験では実行しない (`#[ignore]`)。
//!
//! - 環境変数 `WATAPACHI_PROBE_SAMPLE` が指す WebM/Opus のファイルをローカルの Range サーバーで配って測る
//! - 環境変数 `WATAPACHI_PROBE_SAMPLE_MP3` があれば MP3 でも測る。失敗は表示だけして試験は落とさない
//!   (MP3 が再生できることの確認は `mp3_input_is_playable`)
//! - どちらも未設定なら、スキップの旨を表示して成功で終わる
//!
//! 実行: `cargo test --release --test probe_timing -- --ignored --nocapture`

#[path = "support/http_client.rs"]
mod http_client;
#[path = "support/range_server.rs"]
mod range_server;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use songbird::input::codecs::{get_codec_registry, get_probe};
use songbird::input::{Input, LiveInput};
use watapachi_bot::audio::chunked::{
	ChunkConfig, ChunkedRequest, UrlRefresher, EXPIRY_RECHECK_INTERVAL,
};
use watapachi_bot::domain::{ResolveError, ResolvedStream, TrackKey};

use range_server::RangeServer;

/// 測る回数。
const RUNS: usize = 20;
/// チャンクの大きさ (バイト)。
const CHUNK_SIZE: u64 = 256 * 1024;
/// WebM の試料を指す環境変数。
const ENV_WEBM: &str = "WATAPACHI_PROBE_SAMPLE";
/// MP3 の試料を指す環境変数。
const ENV_MP3: &str = "WATAPACHI_PROBE_SAMPLE_MP3";
/// 各種タイムアウト (秒)。
const TIMEOUT_SECS: u64 = 10;
/// 再試行の回数。
const ATTEMPTS: u32 = 3;

/// 取り直しを使わない偽の UrlRefresher。呼ばれたら失敗を返す。
struct NoRefresh;

#[async_trait]
impl UrlRefresher for NoRefresh {
	/// 常に `ResolveError::Unavailable` を返す。
	async fn refresh(&self, _: &TrackKey, _: &str) -> Result<ResolvedStream, ResolveError> {
		Err(ResolveError::Unavailable)
	}
}

/// 計測用のチャンク設定を作る。
///
/// # 戻り値
/// チャンクの大きさが `CHUNK_SIZE` の設定
fn config() -> ChunkConfig {
	ChunkConfig {
		chunk_size: CHUNK_SIZE,
		initial_chunk_size: 0,
		fetch_timeout: Duration::from_secs(TIMEOUT_SECS),
		refresh_timeout: Duration::from_secs(TIMEOUT_SECS),
		attempts: ATTEMPTS,
		refresh_margin: Duration::from_secs(300),
		available_wait_max: Duration::from_secs(60),
		expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
	}
}

/// 解決結果を作る。
///
/// # 引数
/// - `url`: 配信元の URL
/// - `filesize`: 全長 (バイト)
fn resolved(url: String, filesize: u64) -> ResolvedStream {
	ResolvedStream {
		key: TrackKey("dQw4w9WgXcQ".to_owned()),
		title: "probe".to_owned(),
		duration_s: None,
		url,
		http_headers: BTreeMap::new(),
		filesize,
		format_id: "251".to_owned(),
		expires_at: None,
		available_at: None,
		is_live: false,
		protocol: "https".to_owned(),
		thumbnail: None,
		webpage_url: None,
		hls: None,
	}
}

/// 入力の作成から最初のパケットを得るまでを 1 回測る。
///
/// # 引数
/// - `client`: HTTP クライアント
/// - `server`: 試料を配るサーバー
/// - `filesize`: 試料の全長 (バイト)
///
/// # 戻り値
/// 経過時間。解析か読み取りに失敗したら理由の文字列
async fn measure_once(
	client: &reqwest::Client,
	server: &RangeServer,
	filesize: u64,
) -> Result<Duration, String> {
	let started = Instant::now();
	let request = ChunkedRequest::new(
		client.clone(),
		resolved(server.url("/sample"), filesize),
		Arc::new(NoRefresh),
		config(),
	);
	let input: Input = request.into();
	let playable = input
		.make_playable_async(get_codec_registry(), get_probe())
		.await
		.map_err(|e| format!("解析に失敗: {e}"))?;
	let Input::Live(LiveInput::Parsed(mut parsed), _) = playable else {
		return Err("解析済みの入力にならなかった".to_owned());
	};
	// 読み取りは同期のため、ブロッキング用のスレッドで行う
	let packet = tokio::task::spawn_blocking(move || parsed.format_reader.next_packet())
		.await
		.map_err(|e| format!("読み取りのタスクが失敗: {e}"))?
		.map_err(|e| format!("パケットの読み取りに失敗: {e}"))?;
	if packet.is_none() {
		return Err("パケットが 1 つも無かった".to_owned());
	}
	Ok(started.elapsed())
}

/// 試料のファイルを配り、`RUNS` 回測って中央値と最大を表示する。
///
/// - 失敗したら理由を表示して打ち切る (panic しない)
///
/// # 引数
/// - `label`: 表示の見出し
/// - `env_name`: 試料のパスを持つ環境変数の名前 (表示用)
/// - `path`: 試料のファイルのパス
/// - `content_type`: 応答に付ける Content-Type
async fn run_sample(label: &str, env_name: &str, path: &str, content_type: &str) {
	let data = match std::fs::read(path) {
		Ok(data) => data,
		Err(e) => {
			println!("[{label}] {env_name}={path} を読めない: {e}");
			return;
		}
	};
	let filesize = data.len() as u64;
	let server = RangeServer::start(data).await;
	server.set_content_type(Some(content_type));
	let client = http_client::new_client();
	let mut times = Vec::with_capacity(RUNS);
	for run in 0..RUNS {
		match measure_once(&client, &server, filesize).await {
			Ok(elapsed) => times.push(elapsed),
			Err(reason) => {
				println!("[{label}] {} 回目で失敗したため打ち切る: {reason}", run + 1);
				return;
			}
		}
	}
	times.sort();
	let median = times[times.len() / 2];
	let max = times[times.len() - 1];
	println!(
		"[{label}] {filesize} バイト、{RUNS} 回: 中央値 {:.1} ms、最大 {:.1} ms",
		median.as_secs_f64() * 1000.0,
		max.as_secs_f64() * 1000.0
	);
}

/// WebM/Opus (と、あれば MP3) の、入力の作成から最初のパケットまでの時間を測る。
#[tokio::test]
#[ignore]
async fn webm_first_packet_timing() {
	match std::env::var(ENV_WEBM) {
		Ok(path) => run_sample("webm", ENV_WEBM, &path, "audio/webm").await,
		Err(_) => println!("{ENV_WEBM} が未設定のため WebM の計測を飛ばす"),
	}
	match std::env::var(ENV_MP3) {
		Ok(path) => run_sample("mp3", ENV_MP3, &path, "audio/mpeg").await,
		Err(_) => println!("{ENV_MP3} が未設定のため MP3 の計測を飛ばす"),
	}
}

/// MP3 の入力が解析でき、最初のパケットが読めること。
///
/// - 環境変数 `WATAPACHI_PROBE_SAMPLE_MP3` の MP3 を使う。未設定なら飛ばす
/// - 実行: `WATAPACHI_PROBE_SAMPLE_MP3=a.mp3 cargo test --test probe_timing mp3_input_is_playable -- --ignored --nocapture`
#[tokio::test]
#[ignore]
async fn mp3_input_is_playable() {
	let Ok(path) = std::env::var(ENV_MP3) else {
		println!("{ENV_MP3} が未設定のため MP3 の再生の確認を飛ばす");
		return;
	};
	let data = std::fs::read(&path).unwrap_or_else(|e| panic!("{ENV_MP3}={path} を読めない: {e}"));
	let filesize = data.len() as u64;
	let server = RangeServer::start(data).await;
	server.set_content_type(Some("audio/mpeg"));
	let client = http_client::new_client();
	let result = measure_once(&client, &server, filesize).await;
	assert!(result.is_ok(), "MP3 を再生できない: {result:?}");
}

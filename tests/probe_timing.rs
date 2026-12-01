//! 入力の作成から最初のパケットまでの時間の計測。通常の試験では実行しない (`#[ignore]`)。
//!
//! - 環境変数 `WATAPACHI_PROBE_SAMPLE` が指す WebM/Opus のファイルをローカルの Range サーバーで配って測る
//! - 環境変数 `WATAPACHI_PROBE_SAMPLE_MP3` があれば MP3 でも測る。失敗は表示だけして試験は落とさない
//!   (MP3 が再生できることの確認は `mp3_input_is_playable`)
//! - どちらも未設定なら、スキップの旨を表示して成功で終わる
//! - 環境変数 `WATAPACHI_PROBE_SOUNDCLOUD_URL` があれば、その SoundCloud の曲を本物のワーカーで解決し、
//!   目録・最初のパケット・シーク・位置からの作り直しの時間を測る (`soundcloud_index_and_seek_timing`)。
//!   設定は `config.toml` (無ければ `config.example.toml`)、python は Bot と同じ選び方 (`current.json`) で決める
//! - 環境変数 `NICONICO_PROBE_URLS` (カンマ区切り) があれば、そのニコニコ動画の動画を本物のワーカーで解決し、
//!   解決から最初のパケット・目録・シーク・位置からの作り直しの時間を測る (`niconico_index_and_seek_timing`)。
//!   Cookie はワーカーの設定 (`worker.cookies_browser`) のブラウザのものを使う
//!
//! 実行: `cargo test --release --test probe_timing -- --ignored --nocapture`

#[path = "support/http_client.rs"]
mod http_client;
#[path = "support/range_server.rs"]
mod range_server;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use songbird::input::codecs::{get_codec_registry, get_probe};
use songbird::input::{Input, LiveInput, Parsed};
use symphonia::core::formats::{SeekMode, SeekTo};
use symphonia::core::units::Time;
use url::Url;
use watapachi_bot::app::worker_spec;
use watapachi_bot::audio::chunked::{
	ChunkConfig, ChunkedRequest, UrlRefresher, EXPIRY_RECHECK_INTERVAL,
};
use watapachi_bot::audio::hls::{
	build_index, fetch_key, fetch_playlist, Encryption, HlsIndex, HlsRefreshConfig, HlsRequest,
	HostPolicy, SegmentCipher,
};
use watapachi_bot::config::{Config, HlsSourceConfig};
use watapachi_bot::db::Database;
use watapachi_bot::domain::{Priority, ResolveError, ResolvedStream, TrackKey, TrackKind};
use watapachi_bot::guild::query::{classify, Query};
use watapachi_bot::platform::job::Job;
use watapachi_bot::resolver::cached::{CachedResolver, HttpStreamLength};
use watapachi_bot::resolver::niconico::NiconicoResolver;
use watapachi_bot::resolver::pool::{WorkerClient, WorkerPool};
use watapachi_bot::resolver::soundcloud::SoundCloudResolver;
use watapachi_bot::resolver::Resolver;
use watapachi_bot::update::envs::{select_python, EnvStore};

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
/// SoundCloud の曲の URL を持つ環境変数。
const ENV_SOUNDCLOUD: &str = "WATAPACHI_PROBE_SOUNDCLOUD_URL";
/// SoundCloud の計測の回数 (中央値を出す)。
const SOUNDCLOUD_RUNS: usize = 3;
/// 長い曲でシークする先 (秒)。1 時間 30 分
const LONG_SEEK_SECS: f64 = 5400.0;
/// 長い曲の扱いにする長さの下限 (秒)。これより短い曲は `SHORT_SEEK_RATIO` の位置へシークする
const LONG_TRACK_MIN_SECS: f64 = 5700.0;
/// 短い曲でシークする位置 (長さに対する割合)。
const SHORT_SEEK_RATIO: f64 = 0.8;
/// 設定のファイル (開発機の手元のもの)。
const CONFIG_PATH: &str = "config.toml";
/// `CONFIG_PATH` が無いときに使う設定のファイル。
const CONFIG_EXAMPLE_PATH: &str = "config.example.toml";
/// SoundCloud の曲の題名が分かるまでの仮の題名 (計測では表示しない)。
const LOADING_TITLE: &str = "probe";
/// ニコニコ動画の動画の URL (カンマ区切り) を持つ環境変数。
const ENV_NICONICO: &str = "NICONICO_PROBE_URLS";
/// ニコニコ動画の計測の回数 (動画ごとに中央値を出す)。
const NICONICO_RUNS: usize = 3;
/// ニコニコ動画でシークする位置 (長さに対する割合)。
const NICONICO_SEEK_RATIO: f64 = 0.8;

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
		hls_cookie: None,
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

/// 時間の並びの中央値を返す。
///
/// # 引数
/// - `times`: 測った時間
///
/// # 戻り値
/// 中央値。空なら 0
fn median(times: &[Duration]) -> Duration {
	let mut sorted = times.to_vec();
	sorted.sort();
	sorted.get(sorted.len() / 2).copied().unwrap_or_default()
}

/// 測った時間を、中央値と各回のミリ秒の文字列にする。
///
/// # 引数
/// - `times`: 測った時間
///
/// # 戻り値
/// `"中央値 X ms (a / b / c)"` の形
fn describe(times: &[Duration]) -> String {
	let each: Vec<String> = times
		.iter()
		.map(|t| format!("{:.0}", t.as_secs_f64() * 1000.0))
		.collect();
	format!(
		"中央値 {:.0} ms ({})",
		median(times).as_secs_f64() * 1000.0,
		each.join(" / ")
	)
}

/// 目録付きの解決結果から入力を作って解析し、`start_at` が Some ならそこへシークし、最初のパケットを読む。
///
/// - シークは Songbird のミキサーと同じ `SeekMode::Accurate` で行う
///
/// # 引数
/// - `client`: 転送をたどらない HTTP クライアント
/// - `stream`: 解決結果
/// - `index`: 断片の目録
/// - `config`: 設定全体 (チャンクの設定に使う)
/// - `hls`: 一覧の取り直しの設定 (曲の種類に合うもの)
/// - `start_at`: シークの先 (秒)
///
/// # 戻り値
/// 解析済みの入力と、シークの着いた位置 (秒、シークしなければ None)。失敗なら理由の文字列
async fn open_hls(
	client: &reqwest::Client,
	stream: &ResolvedStream,
	index: Arc<HlsIndex>,
	config: &Config,
	hls: HlsRefreshConfig,
	start_at: Option<f64>,
) -> Result<(Parsed, Option<f64>), String> {
	let request = HlsRequest::new(
		client.clone(),
		stream.clone(),
		index,
		Arc::new(NoRefresh),
		ChunkConfig::from_config(config),
		hls,
	);
	let input: Input = request.into();
	let playable = input
		.make_playable_async(get_codec_registry(), get_probe())
		.await
		.map_err(|e| format!("解析に失敗: {e}"))?;
	let Input::Live(LiveInput::Parsed(parsed), _) = playable else {
		return Err("解析済みの入力にならなかった".to_owned());
	};
	match start_at {
		Some(secs) => {
			let (parsed, landed) = seek_and_read(parsed, secs).await?;
			Ok((parsed, Some(landed)))
		}
		None => Ok((read_packet(parsed).await?, None)),
	}
}

/// 次のパケットを 1 つ読む。読み取りは同期のため、ブロッキング用のスレッドで行う。
///
/// # 引数
/// - `parsed`: 解析済みの入力
///
/// # 戻り値
/// 読んだ後の入力。読めなければ理由の文字列
async fn read_packet(mut parsed: Parsed) -> Result<Parsed, String> {
	tokio::task::spawn_blocking(move || match parsed.format_reader.next_packet() {
		Ok(Some(_)) => Ok(parsed),
		Ok(None) => Err("パケットが 1 つも無かった".to_owned()),
		Err(e) => Err(format!("パケットの読み取りに失敗: {e}")),
	})
	.await
	.map_err(|e| format!("読み取りのタスクが失敗: {e}"))?
}

/// `secs` へシークし、次のパケットを 1 つ読む。ブロッキング用のスレッドで行う。
///
/// # 引数
/// - `parsed`: 解析済みの入力
/// - `secs`: シークの先 (秒)
///
/// # 戻り値
/// 読んだ後の入力と、着いた位置 (秒)。失敗なら理由の文字列
async fn seek_and_read(mut parsed: Parsed, secs: f64) -> Result<(Parsed, f64), String> {
	tokio::task::spawn_blocking(move || {
		let time =
			Time::try_from_secs_f64(secs).ok_or_else(|| format!("{secs} 秒を時刻にできない"))?;
		let track = parsed.track_id;
		let seeked = parsed
			.format_reader
			.seek(
				SeekMode::Accurate,
				SeekTo::Time {
					time,
					track_id: Some(track),
				},
			)
			.map_err(|e| format!("シークに失敗: {e}"))?;
		parsed.decoder.reset();
		let landed = parsed
			.format_reader
			.tracks()
			.iter()
			.find(|t| t.id == track)
			.and_then(|t| t.time_base)
			.and_then(|base| base.calc_time(seeked.actual_ts))
			.map_or(f64::NAN, |t| t.as_secs_f64());
		match parsed.format_reader.next_packet() {
			Ok(Some(_)) => Ok((parsed, landed)),
			Ok(None) => Err("シークの後にパケットが無かった".to_owned()),
			Err(e) => Err(format!("シークの後の読み取りに失敗: {e}")),
		}
	})
	.await
	.map_err(|e| format!("読み取りのタスクが失敗: {e}"))?
}

/// 計測に使う設定を読む。`CONFIG_PATH` が無ければ `CONFIG_EXAMPLE_PATH` を使う。
///
/// # 戻り値
/// 設定。読めなければ理由の文字列
fn load_probe_config() -> Result<Config, String> {
	let path = if Path::new(CONFIG_PATH).exists() {
		CONFIG_PATH
	} else {
		CONFIG_EXAMPLE_PATH
	};
	Config::load(Path::new(path)).map_err(|e| format!("{path} を読めない: {e}"))
}

/// SoundCloud の曲を本物のワーカーで解決し、目録・最初のパケット・シーク・位置からの作り直しの時間を測る。
///
/// - 環境変数 `WATAPACHI_PROBE_SOUNDCLOUD_URL` の曲を使う。未設定なら飛ばす
/// - 計測の前に 1 回解決して捨てる (ワーカーの起動の時間を除くため)
/// - 各回で次を測り、`SOUNDCLOUD_RUNS` 回の中央値を出す
///   - 解決: `SoundCloudResolver::resolve` (ワーカーの解決と目録)
///   - 目録: 同じ一覧の URL で `fetch_playlist` と `build_index` をやり直した時間
///   - 最初のパケット: 入力の作成から最初のパケットまで
///   - シーク: 読み始めた入力で `LONG_SEEK_SECS` (短い曲は `SHORT_SEEK_RATIO` の位置) へシークし、次のパケットまで
///   - 作り直し: `SoundCloudResolver::refresh` (解決と目録) から、同じ位置へシークして最初のパケットまで
/// - 実行: `WATAPACHI_PROBE_SOUNDCLOUD_URL=https://soundcloud.com/a/b cargo test --release --test probe_timing soundcloud -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn soundcloud_index_and_seek_timing() {
	let Ok(url) = std::env::var(ENV_SOUNDCLOUD) else {
		println!("{ENV_SOUNDCLOUD} が未設定のため SoundCloud の計測を飛ばす");
		return;
	};
	let key = match classify(&url) {
		Query::Track(key) if key.kind() == TrackKind::SoundCloud => key,
		other => panic!("{ENV_SOUNDCLOUD} が SoundCloud の曲の URL ではない: {other:?}"),
	};
	let config = load_probe_config().unwrap();
	let store = EnvStore::new(&config.paths.worker_envs);
	let (python, _) = select_python(&store, &config.paths.worker_python);
	println!("[soundcloud] python: {}", python.display());
	let job = Arc::new(Job::new().unwrap());
	let pool = Arc::new(WorkerPool::start(
		worker_spec(&config, &python),
		&config.worker,
		job,
	));
	let dir = tempfile::tempdir().unwrap();
	let database = Database::open(&dir.path().join("probe.db"), &config.db).unwrap();
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	let media_http = reqwest::Client::builder().build().unwrap();
	let hls_http = reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap();
	let length = HttpStreamLength::new(
		media_http,
		Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
	);
	let cached = Arc::new(CachedResolver::new(
		Arc::clone(&pool) as Arc<dyn WorkerClient>,
		database.handles.clone(),
		Arc::new(length),
		config.cache.clone(),
		config.playback.clone(),
		LOADING_TITLE.to_owned(),
	));
	let soundcloud = SoundCloudResolver::new(cached, hls_http.clone(), config.soundcloud.clone());
	let policy = HostPolicy::from_source(&HlsSourceConfig::from(&config.soundcloud));

	let warm = Instant::now();
	let first = soundcloud
		.resolve(&key, Priority::Interactive)
		.await
		.unwrap();
	println!(
		"[soundcloud] ワーカーの起動を含む最初の解決: {:.0} ms",
		warm.elapsed().as_secs_f64() * 1000.0
	);
	let first_index = first.hls.clone().expect("目録が作られなかった");
	let total_secs: f64 = first_index
		.segments()
		.iter()
		.map(|s| s.duration().as_secs_f64())
		.sum();
	let target = if total_secs >= LONG_TRACK_MIN_SECS {
		LONG_SEEK_SECS
	} else {
		total_secs * SHORT_SEEK_RATIO
	};
	println!(
		"[soundcloud] 形式 {}、断片 {}、長さ {:.1} 秒、全長 {} バイト、見出し {} バイト、シークの先 {:.1} 秒",
		first.format_id,
		first_index.segments().len(),
		total_secs,
		first_index.total_len(),
		first_index.head().len(),
		target
	);

	let mut resolves = Vec::new();
	let mut indexes = Vec::new();
	let mut firsts = Vec::new();
	let mut seeks = Vec::new();
	let mut restores = Vec::new();
	let mut restore_resolves = Vec::new();
	for run in 0..SOUNDCLOUD_RUNS {
		let started = Instant::now();
		let stream = soundcloud
			.resolve(&key, Priority::Interactive)
			.await
			.unwrap();
		resolves.push(started.elapsed());
		let index = stream.hls.clone().expect("目録が作られなかった");

		let playlist_url = Url::parse(&stream.url).unwrap();
		let started = Instant::now();
		let playlist = fetch_playlist(
			&hls_http,
			&playlist_url,
			&policy,
			config.soundcloud.max_segments,
			Duration::from_secs(config.soundcloud.index_timeout_secs),
			None,
			Encryption::Reject,
		)
		.await
		.unwrap();
		let rebuilt = build_index(
			&hls_http,
			playlist,
			&HlsSourceConfig::from(&config.soundcloud),
			None,
			None,
		)
		.await
		.unwrap();
		indexes.push(started.elapsed());
		assert_eq!(rebuilt.total_len(), index.total_len());

		let started = Instant::now();
		let (parsed, _) = open_hls(
			&hls_http,
			&stream,
			Arc::clone(&index),
			&config,
			HlsRefreshConfig::soundcloud_from_config(&config),
			None,
		)
		.await
		.unwrap();
		firsts.push(started.elapsed());

		let started = Instant::now();
		let (_parsed, landed) = seek_and_read(parsed, target).await.unwrap();
		seeks.push(started.elapsed());

		let started = Instant::now();
		let fresh = soundcloud
			.refresh(&key, Some(&stream.format_id))
			.await
			.unwrap();
		restore_resolves.push(started.elapsed());
		let fresh_index = fresh.hls.clone().expect("作り直しで目録が作られなかった");
		let (_restored, restored_at) = open_hls(
			&hls_http,
			&fresh,
			fresh_index,
			&config,
			HlsRefreshConfig::soundcloud_from_config(&config),
			Some(target),
		)
		.await
		.unwrap();
		restores.push(started.elapsed());
		println!(
			"[soundcloud] {} 回目: シークの着地 {:.2} 秒、作り直しの着地 {:.2} 秒",
			run + 1,
			landed,
			restored_at.unwrap_or(f64::NAN)
		);
	}
	println!(
		"[soundcloud] 解決 (ワーカー + 目録): {}",
		describe(&resolves)
	);
	println!("[soundcloud] 目録 (一覧 + 見出し): {}", describe(&indexes));
	println!(
		"[soundcloud] 入力の作成から最初のパケット: {}",
		describe(&firsts)
	);
	println!("[soundcloud] シークから次のパケット: {}", describe(&seeks));
	println!(
		"[soundcloud] 作り直し (解決 + 目録 + 開いてシークし最初のパケット): {}",
		describe(&restores)
	);
	println!(
		"[soundcloud] 作り直しのうち解決 + 目録: {}",
		describe(&restore_resolves)
	);
	pool.shutdown().await;
}

/// ニコニコ動画の解決結果から、一覧を取り、鍵を 1 回だけ取って暗号化した断片の目録を作る。
///
/// - `NiconicoResolver` が解決の中で行う手順 (一覧 → 鍵 → 目録) と同じ。時間を解決と分けて測るために使う
/// - 鍵の URL は 1 回しか使えない配信があるため、同じ解決結果で 2 回呼ばない
///
/// # 引数
/// - `client`: 転送をたどらない HTTP クライアント
/// - `stream`: ワーカーの解決結果 (`url` は一覧の URL、`hls_cookie` を要求に付ける)
/// - `config`: 設定全体 (`[niconico]` を使う)
///
/// # 戻り値
/// 断片の目録。失敗なら理由の文字列 (URL・鍵・Cookie は含めない)
///
/// # 例
/// `let index = niconico_index(&hls_http, &stream, &config).await?;`
async fn niconico_index(
	client: &reqwest::Client,
	stream: &ResolvedStream,
	config: &Config,
) -> Result<HlsIndex, String> {
	let source = HlsSourceConfig::from(&config.niconico);
	let policy = HostPolicy::from_source(&source);
	let limit = Duration::from_secs(config.niconico.index_timeout_secs);
	let url = Url::parse(&stream.url).map_err(|_| "一覧の URL を読めない".to_owned())?;
	let cookie = stream
		.hls_cookie
		.as_ref()
		.map(|cookie| cookie.as_str().to_owned())
		.ok_or_else(|| "解決結果に配信の Cookie が無い".to_owned())?;
	let playlist = fetch_playlist(
		client,
		&url,
		&policy,
		config.niconico.max_segments,
		limit,
		Some(&cookie),
		Encryption::AllowAes128,
	)
	.await
	.map_err(|e| format!("一覧の取得に失敗: {e}"))?;
	let cipher = match playlist.key() {
		Some(key_ref) => {
			let key = fetch_key(client, key_ref.uri(), &policy, Some(&cookie), limit)
				.await
				.map_err(|e| format!("鍵の取得に失敗: {e}"))?;
			Some(SegmentCipher::new(
				key,
				key_ref.iv(),
				playlist.media_sequence(),
			))
		}
		None => None,
	};
	build_index(client, playlist, &source, cipher, Some(&cookie))
		.await
		.map_err(|e| format!("目録の作成に失敗: {e}"))
}

/// ニコニコ動画の動画を本物のワーカーで解決し、解決から最初のパケット・目録・シーク・位置からの作り直しの時間を測る。
///
/// - 環境変数 `NICONICO_PROBE_URLS` (カンマ区切り) の動画を使う。未設定なら飛ばす
/// - 動画ごとに、最初に `NiconicoResolver::resolve` で 1 回解決して形を表示する
///   (最初の動画ではワーカーの起動の時間を含む)
/// - 各回で次を測り、動画ごとに `NICONICO_RUNS` 回の中央値を出す
///   - ワーカー: `CachedResolver` の解決 (ニコニコ動画は解決のキャッシュを使わない)
///   - 目録: 一覧 + 鍵 + 目録 (`NiconicoResolver` の解決の中の手順と同じ)
///   - 解決から最初のパケット: ワーカー + 目録 + 入力の作成から最初のパケットまで
///   - シーク: 読み始めた入力で長さの `NICONICO_SEEK_RATIO` の位置へシークし、次のパケットまで
///   - 作り直し: `NiconicoResolver::refresh` (解決と目録) から、同じ位置へシークして最初のパケットまで
/// - 一覧・鍵・断片の URL、鍵、Cookie は表示しない
/// - 実行: `NICONICO_PROBE_URLS=https://www.nicovideo.jp/watch/sm9 cargo test --release --test probe_timing niconico -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn niconico_index_and_seek_timing() {
	let Ok(urls) = std::env::var(ENV_NICONICO) else {
		println!("{ENV_NICONICO} が未設定のためニコニコ動画の計測を飛ばす");
		return;
	};
	let keys: Vec<TrackKey> = urls
		.split(',')
		.map(str::trim)
		.filter(|url| !url.is_empty())
		.map(|url| match classify(url) {
			Query::Track(key) if key.kind() == TrackKind::Niconico => key,
			other => panic!("{ENV_NICONICO} にニコニコ動画の動画でない URL がある: {other:?}"),
		})
		.collect();
	let config = load_probe_config().unwrap();
	let store = EnvStore::new(&config.paths.worker_envs);
	let (python, _) = select_python(&store, &config.paths.worker_python);
	println!("[niconico] python: {}", python.display());
	let job = Arc::new(Job::new().unwrap());
	let pool = Arc::new(WorkerPool::start(
		worker_spec(&config, &python),
		&config.worker,
		job,
	));
	let dir = tempfile::tempdir().unwrap();
	let database = Database::open(&dir.path().join("probe.db"), &config.db).unwrap();
	// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
	let _ = rustls::crypto::ring::default_provider().install_default();
	let media_http = reqwest::Client::builder().build().unwrap();
	let hls_http = reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap();
	let length = HttpStreamLength::new(
		media_http,
		Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
	);
	let cached = Arc::new(CachedResolver::new(
		Arc::clone(&pool) as Arc<dyn WorkerClient>,
		database.handles.clone(),
		Arc::new(length),
		config.cache.clone(),
		config.playback.clone(),
		LOADING_TITLE.to_owned(),
	));
	let niconico = NiconicoResolver::new(
		Arc::clone(&cached),
		hls_http.clone(),
		config.niconico.clone(),
	);
	let hls_config = || {
		HlsRefreshConfig::from_source(
			&HlsSourceConfig::from(&config.niconico),
			Duration::from_secs(config.playback.chunk_fetch_timeout_secs),
			Encryption::AllowAes128,
		)
	};

	for key in &keys {
		let label = key.log_label();
		let warm = Instant::now();
		let first = match niconico.resolve(key, Priority::Interactive).await {
			Ok(first) => first,
			Err(e) => {
				println!("[niconico {label}] 解決に失敗したため飛ばす: {e}");
				continue;
			}
		};
		println!(
			"[niconico {label}] 最初の解決 (ワーカー + 目録): {:.0} ms",
			warm.elapsed().as_secs_f64() * 1000.0
		);
		let Some(first_index) = first.hls.clone() else {
			// 目録なしで流す失敗 (想定の形から外れた一覧など) は解決の失敗にならないため、
			// 手順をやり直して理由を表示し、この動画を飛ばす
			let stream = cached.resolve(key, Priority::Interactive).await.unwrap();
			let reason = match niconico_index(&hls_http, &stream, &config).await {
				Ok(_) => "やり直しでは作れた".to_owned(),
				Err(reason) => reason,
			};
			println!("[niconico {label}] 目録が作られなかったため飛ばす: {reason}");
			continue;
		};
		let total_secs: f64 = first_index
			.segments()
			.iter()
			.map(|s| s.duration().as_secs_f64())
			.sum();
		let target = total_secs * NICONICO_SEEK_RATIO;
		println!(
			"[niconico {label}] 形式 {}、断片 {}、長さ {:.1} 秒、全長 {} バイト、見出し {} バイト、暗号化 {}、シークの先 {:.1} 秒",
			first.format_id,
			first_index.segments().len(),
			total_secs,
			first_index.total_len(),
			first_index.head().len(),
			first_index.cipher().is_some(),
			target
		);

		let mut workers = Vec::new();
		let mut indexes = Vec::new();
		let mut firsts = Vec::new();
		let mut seeks = Vec::new();
		let mut restores = Vec::new();
		let mut restore_resolves = Vec::new();
		for run in 0..NICONICO_RUNS {
			let started = Instant::now();
			let mut stream = cached.resolve(key, Priority::Interactive).await.unwrap();
			workers.push(started.elapsed());
			let index_started = Instant::now();
			let index = Arc::new(niconico_index(&hls_http, &stream, &config).await.unwrap());
			indexes.push(index_started.elapsed());
			stream.filesize = index.total_len();
			stream.hls = Some(Arc::clone(&index));
			let (parsed, _) = open_hls(&hls_http, &stream, index, &config, hls_config(), None)
				.await
				.unwrap();
			firsts.push(started.elapsed());

			let started = Instant::now();
			let (_parsed, landed) = seek_and_read(parsed, target).await.unwrap();
			seeks.push(started.elapsed());

			let started = Instant::now();
			let fresh = niconico
				.refresh(key, Some(&stream.format_id))
				.await
				.unwrap();
			restore_resolves.push(started.elapsed());
			let fresh_index = fresh.hls.clone().expect("作り直しで目録が作られなかった");
			let (_restored, restored_at) = open_hls(
				&hls_http,
				&fresh,
				fresh_index,
				&config,
				hls_config(),
				Some(target),
			)
			.await
			.unwrap();
			restores.push(started.elapsed());
			println!(
				"[niconico {label}] {} 回目: シークの着地 {:.2} 秒、作り直しの着地 {:.2} 秒",
				run + 1,
				landed,
				restored_at.unwrap_or(f64::NAN)
			);
		}
		println!("[niconico {label}] ワーカーの解決: {}", describe(&workers));
		println!(
			"[niconico {label}] 目録 (一覧 + 鍵 + 見出し): {}",
			describe(&indexes)
		);
		println!(
			"[niconico {label}] 解決から最初のパケット (ワーカー + 目録 + 開く): {}",
			describe(&firsts)
		);
		println!(
			"[niconico {label}] シークから次のパケット: {}",
			describe(&seeks)
		);
		println!(
			"[niconico {label}] 作り直し (解決 + 目録 + 開いてシークし最初のパケット): {}",
			describe(&restores)
		);
		println!(
			"[niconico {label}] 作り直しのうち解決 + 目録: {}",
			describe(&restore_resolves)
		);
	}
	pool.shutdown().await;
}

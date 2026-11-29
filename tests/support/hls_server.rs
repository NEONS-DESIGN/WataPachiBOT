//! 試験用の HLS の配信。axum で 127.0.0.1 の空きポートに立てる。
//!
//! - ディレクトリの中のファイルをパス (`/<ファイル名>`) ごとに返す。Range に応じ (206 と `Content-Range`)、
//!   Range が無ければ 200 で全体を返す
//! - 一覧 (`.m3u8`) は、断片の行 (印でない行) に `?expires=<値>` を付けて返せる
//! - 失敗の注入: 断片ごとの転送 (302)、全応答の遅れ、ファイルの中身の差し替え
//! - 受けた要求のパス・問い合わせ・Range を記録する
//!
//! 呼び出し方:
//! ```ignore
//! let server = HlsServer::start_fixture("tests/fixtures/hls", Some(1_900_000_000)).await;
//! let playlist = server.playlist();
//! server.redirect_segment(3, "https://evil.example/x");
//! let requests = server.requests();
//! ```

#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::response::Response;
use axum::Router;
use tokio::task::JoinHandle;
use url::Url;
use watapachi_bot::audio::hls::{parse_playlist, HlsPlaylist, HostPolicy};

/// 試験の配信のホスト。試験の許可の一覧に入れる
pub const TEST_HOST: &str = "127.0.0.1";
/// 一覧の断片の数の上限 (試験の一覧の読み取りに使う)
const TEST_MAX_SEGMENTS: u32 = 10_000;

/// 受けた要求 1 件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
	/// 要求のパス (`/seg000.m4s` など)
	pub path: String,
	/// 問い合わせ (`expires=…` など)。無ければ None
	pub query: Option<String>,
	/// Range の開始と終了 (終端を含む)。Range が無ければ None
	pub range: Option<(u64, u64)>,
	/// 受信した時刻
	pub at: SystemTime,
}

/// 注入する失敗と記録。
#[derive(Default)]
struct Faults {
	delay: Duration,
	/// パスごとの転送先 (302 の Location)
	redirects: HashMap<String, String>,
	recorded: Vec<Recorded>,
}

/// サーバーの共有状態。
struct Shared {
	/// パス (`/<ファイル名>`) ごとの中身。一覧は問い合わせを足した後のもの。`replace_file` で差し替えられる
	files: Mutex<HashMap<String, Bytes>>,
	faults: Mutex<Faults>,
}

/// 起動中の配信。破棄すると停止する。
pub struct HlsServer {
	addr: SocketAddr,
	shared: Arc<Shared>,
	/// 一覧のパス
	playlist_path: String,
	/// 断片のパス (一覧の順)
	segment_paths: Vec<String>,
	task: JoinHandle<()>,
}

/// `bytes=a-b` を解釈する。`b` が無いか全長を超えれば終端まで。
fn parse_range(value: &str, len: u64) -> Option<(u64, u64)> {
	let spec = value.strip_prefix("bytes=")?;
	let (start, end) = spec.split_once('-')?;
	let start: u64 = start.parse().ok()?;
	let last = len.checked_sub(1)?;
	let end: u64 = if end.is_empty() {
		last
	} else {
		end.parse::<u64>().ok()?.min(last)
	};
	Some((start, end))
}

/// 一覧の断片の行に `?expires=<値>` を付ける。
fn with_expires(text: &str, expires: Option<i64>) -> String {
	let Some(expires) = expires else {
		return text.to_owned();
	};
	text.lines()
		.map(|line| {
			if line.is_empty() || line.starts_with('#') {
				line.to_owned()
			} else {
				format!("{line}?expires={expires}")
			}
		})
		.collect::<Vec<_>>()
		.join("\n")
}

/// すべてのパスを受ける処理。
async fn handle(State(shared): State<Arc<Shared>>, uri: Uri, headers: HeaderMap) -> Response {
	let path = uri.path().to_owned();
	let data = shared.files.lock().unwrap().get(&path).cloned();
	let len = data.as_ref().map_or(0, |d| d.len() as u64);
	let range = headers
		.get(header::RANGE)
		.and_then(|v| v.to_str().ok())
		.and_then(|v| parse_range(v, len));
	let (delay, redirect) = {
		let mut faults = shared.faults.lock().unwrap();
		faults.recorded.push(Recorded {
			path: path.clone(),
			query: uri.query().map(str::to_owned),
			range,
			at: SystemTime::now(),
		});
		(faults.delay, faults.redirects.get(&path).cloned())
	};
	if !delay.is_zero() {
		tokio::time::sleep(delay).await;
	}
	if let Some(location) = redirect {
		return Response::builder()
			.status(StatusCode::FOUND)
			.header(header::LOCATION, location)
			.body(Body::empty())
			.unwrap();
	}
	let Some(data) = data else {
		return Response::builder()
			.status(StatusCode::NOT_FOUND)
			.body(Body::empty())
			.unwrap();
	};
	let Some((start, end)) = range else {
		if headers.contains_key(header::RANGE) {
			return Response::builder()
				.status(StatusCode::RANGE_NOT_SATISFIABLE)
				.header(header::CONTENT_RANGE, format!("bytes */{len}"))
				.body(Body::empty())
				.unwrap();
		}
		return Response::builder()
			.status(StatusCode::OK)
			.header(header::CONTENT_LENGTH, len)
			.body(Body::from(data))
			.unwrap();
	};
	if start >= len || end < start {
		return Response::builder()
			.status(StatusCode::RANGE_NOT_SATISFIABLE)
			.header(header::CONTENT_RANGE, format!("bytes */{len}"))
			.body(Body::empty())
			.unwrap();
	}
	let slice = data.slice(start as usize..=end as usize);
	Response::builder()
		.status(StatusCode::PARTIAL_CONTENT)
		.header(header::CONTENT_LENGTH, slice.len())
		.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{len}"))
		.body(Body::from(slice))
		.unwrap()
}

impl HlsServer {
	/// `dir` の中のファイルを返す配信を起動する。一覧は `playlist.m3u8`。
	///
	/// - `expires` があれば、一覧の断片の URL に `?expires=<値>` を付ける
	pub async fn start_fixture(dir: &str, expires: Option<i64>) -> Self {
		let mut files = HashMap::new();
		let mut playlist_text = None;
		for entry in std::fs::read_dir(dir).unwrap() {
			let entry = entry.unwrap();
			let name = entry.file_name().to_string_lossy().into_owned();
			let bytes = std::fs::read(entry.path()).unwrap();
			if name.ends_with(".m3u8") {
				let text = with_expires(&String::from_utf8(bytes).unwrap(), expires);
				playlist_text = Some(text.clone());
				files.insert(format!("/{name}"), Bytes::from(text));
			} else {
				files.insert(format!("/{name}"), Bytes::from(bytes));
			}
		}
		let playlist_text = playlist_text.expect("一覧 (.m3u8) がありません");
		let segment_paths = playlist_text
			.lines()
			.filter(|line| !line.is_empty() && !line.starts_with('#'))
			.map(|line| format!("/{}", line.split('?').next().unwrap()))
			.collect();
		let shared = Arc::new(Shared {
			files: Mutex::new(files),
			faults: Mutex::new(Faults::default()),
		});
		let app = Router::new()
			.fallback(handle)
			.with_state(Arc::clone(&shared));
		let listener = tokio::net::TcpListener::bind((TEST_HOST, 0)).await.unwrap();
		let addr = listener.local_addr().unwrap();
		let task = tokio::spawn(async move {
			let _ = axum::serve(listener, app).await;
		});
		Self {
			addr,
			shared,
			playlist_path: "/playlist.m3u8".to_owned(),
			segment_paths,
			task,
		}
	}

	/// パスから URL を作る。例: `server.url("/seg000.m4s")`
	pub fn url(&self, path: &str) -> Url {
		Url::parse(&format!("http://{}{}", self.addr, path)).unwrap()
	}

	/// 一覧の URL。
	pub fn playlist_url(&self) -> Url {
		self.url(&self.playlist_path)
	}

	/// 試験の配信を許す判定 (http を許す)。
	pub fn policy(&self) -> HostPolicy {
		HostPolicy::new(vec![TEST_HOST.to_owned()], false)
	}

	/// 配信する一覧を、この配信の URL に直して読む。
	pub fn playlist(&self) -> HlsPlaylist {
		let text = self.file(&self.playlist_path);
		let text = std::str::from_utf8(&text).unwrap();
		parse_playlist(
			text,
			&self.playlist_url(),
			&self.policy(),
			TEST_MAX_SEGMENTS,
		)
		.unwrap()
	}

	/// 一覧の断片の数。
	pub fn segment_count(&self) -> usize {
		self.segment_paths.len()
	}

	/// 断片 `index` (0 始まり) のパス。
	pub fn segment_path(&self, index: usize) -> &str {
		&self.segment_paths[index]
	}

	/// パスのファイルの中身。
	pub fn file(&self, path: &str) -> Bytes {
		self.shared
			.files
			.lock()
			.unwrap()
			.get(path)
			.cloned()
			.unwrap()
	}

	/// パスのファイルの中身を `data` に差し替える (形の崩れた断片の試験に使う)。
	pub fn replace_file(&self, path: &str, data: Vec<u8>) {
		self.shared
			.files
			.lock()
			.unwrap()
			.insert(path.to_owned(), Bytes::from(data));
	}

	/// 断片 `index` への要求に、`location` への 302 を返す。
	pub fn redirect_segment(&self, index: usize, location: &str) {
		let path = self.segment_paths[index].clone();
		self.shared
			.faults
			.lock()
			.unwrap()
			.redirects
			.insert(path, location.to_owned());
	}

	/// すべての応答を `delay` だけ遅らせる。
	pub fn set_delay(&self, delay: Duration) {
		self.shared.faults.lock().unwrap().delay = delay;
	}

	/// これまでに受けた要求。
	pub fn requests(&self) -> Vec<Recorded> {
		self.shared.faults.lock().unwrap().recorded.clone()
	}

	/// パスへの要求の数。
	pub fn request_count(&self, path: &str) -> usize {
		self.requests().iter().filter(|r| r.path == path).count()
	}
}

impl Drop for HlsServer {
	fn drop(&mut self) {
		self.task.abort();
	}
}

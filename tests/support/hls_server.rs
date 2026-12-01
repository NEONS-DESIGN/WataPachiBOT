//! 試験用の HLS の配信。axum で 127.0.0.1 の空きポートに立てる。
//!
//! - ディレクトリの中のファイルをパス (`/<ファイル名>`) ごとに返す。Range に応じ (206 と `Content-Range`)、
//!   Range が無ければ 200 で全体を返す
//! - 一覧 (`.m3u8`) は、断片の行 (印でない行) に `?expires=<値>` を付けて返せる
//! - 失敗の注入: 断片ごとの転送 (302)、全応答の遅れ、ファイルの中身の差し替え、
//!   古い URL の断片への 403 (`forbid_after`)、取り直した URL も含めた 403 (`forbid_all_after`)、
//!   一覧の応答だけの遅れ (`set_playlist_delay`)、次に返す一覧の `EXTINF` の書き換え、
//!   断片の Range の無視 (`ignore_segment_ranges`。200 で全体を返す。`ignore_segment_ranges_chunked` は
//!   `Content-Length` を付けずに chunked で返す)、
//!   パスごとの Cookie の要求 (`require_cookie`。違えば 403)、2 回目からの中身の差し替え (`change_after_first`)、
//!   取り直した URL (`gen=<n>` 付き) だけに返す中身 (`replace_fresh_file`)
//! - 受けた要求のパス・問い合わせ・Range・Cookie、一覧の取得の数、断片の本文として返したバイト数を記録する
//! - `fresh_refresher` は、この配信の一覧の URL を返す `UrlRefresher` (取り直しの試験に使う)。
//!   `fresh_refresher_with_cookie` は解決結果に `hls_cookie` も付ける
//!
//! 呼び出し方:
//! ```ignore
//! let server = HlsServer::start_fixture("tests/fixtures/hls", Some(1_900_000_000)).await;
//! let playlist = server.playlist();
//! server.redirect_segment(3, "https://evil.example/x");
//! let requests = server.requests();
//! ```

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::response::Response;
use axum::Router;
use tokio::task::JoinHandle;
use url::Url;
use watapachi_bot::audio::chunked::UrlRefresher;
use watapachi_bot::audio::hls::{parse_playlist, Encryption, HlsPlaylist, HostPolicy};
use watapachi_bot::domain::{HlsCookie, ResolveError, ResolvedStream, TrackKey};

/// 試験の配信のホスト。試験の許可の一覧に入れる
pub const TEST_HOST: &str = "127.0.0.1";
/// 一覧の断片の数の上限 (試験の一覧の読み取りに使う)
pub const TEST_MAX_SEGMENTS: u32 = 10_000;
/// 試験の曲の識別子
pub const TEST_TRACK: &str = "https://soundcloud.com/artist/track";
/// 試験の曲の形式
pub const TEST_FORMAT_ID: &str = "hls_aac_160k";
/// 取り直しの一覧の断片の URL に付ける、取り直しの回数の問い合わせの名前
const GENERATION_QUERY: &str = "gen";
/// chunked で返すときの 1 回の送信の大きさ (本文を複数に分けて送るため、断片より小さくする)
const CHUNKED_PART_BYTES: usize = 4096;
/// `alter_next_playlist_extinf` で 1 つ目の断片の長さに書き換える値
const ALTERED_EXTINF: &str = "#EXTINF:2.500000,";

/// 受けた要求 1 件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
	/// 要求のパス (`/seg000.m4s` など)
	pub path: String,
	/// 問い合わせ (`expires=…` など)。無ければ None
	pub query: Option<String>,
	/// Range の開始と終了 (終端を含む)。Range が無ければ None
	pub range: Option<(u64, u64)>,
	/// `Cookie` の見出しの値。無ければ None
	pub cookie: Option<String>,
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
	/// 古い URL (取り直しの回数の問い合わせが無い URL) の断片を 403 にし始める、仕掛けた後の断片の要求の番号 (1 始まり)
	forbid_from: Option<usize>,
	/// `forbid_after` を仕掛けた後の断片の要求の数
	segment_requests_since_forbid: usize,
	/// 取り直した URL (取り直しの回数の問い合わせが有る URL) も 403 にするか
	forbid_fresh: bool,
	/// 一覧の応答だけに足す遅れ
	playlist_delay: Duration,
	/// 応答を返し終えていない要求の数
	in_flight: usize,
	/// HTTP で返した一覧の数
	playlist_fetches: usize,
	/// 次に返す一覧の 1 つ目の `EXTINF` を書き換えるか
	alter_next_extinf: bool,
	/// 断片の本文として返したバイト数 (206 の本文の合計)
	body_bytes: u64,
	/// 断片の Range を無視して 200 で全体を返すか
	ignore_segment_range: bool,
	/// Range を無視した断片の 200 を、`Content-Length` を付けずに chunked で返すか
	chunked_segments: bool,
	/// パスごとに求める `Cookie` の値。違えば 403
	required_cookies: HashMap<String, String>,
	/// パスごとの、常に返す失敗の状態コード
	error_statuses: HashMap<String, StatusCode>,
	/// パスごとの、2 回目からの中身
	later_bodies: HashMap<String, Bytes>,
	/// 1 回目の中身を返し終えたパス
	served_once: HashSet<String>,
	/// パスごとの、取り直した URL (`gen=<n>` 付き) への要求に返す中身
	fresh_bodies: HashMap<String, Bytes>,
}

/// サーバーの共有状態。
struct Shared {
	/// パス (`/<ファイル名>`) ごとの中身。一覧は問い合わせを足した後のもの。`replace_file` で差し替えられる
	files: Mutex<HashMap<String, Bytes>>,
	faults: Mutex<Faults>,
	/// 一覧のパス
	playlist_path: String,
	/// 断片のパス (一覧の順)
	segment_paths: Vec<String>,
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

/// HTTP で返す一覧の本文を作る。
///
/// - `generation` があれば、断片の行に取り直しの回数 (`gen=<n>`) の問い合わせを足す
/// - `alter` なら、1 つ目の `EXTINF` を書き換える
fn served_playlist(text: &[u8], generation: Option<usize>, alter: bool) -> Bytes {
	let text = std::str::from_utf8(text).unwrap();
	let mut altered = !alter;
	let lines: Vec<String> = text
		.lines()
		.map(|line| {
			if line.starts_with("#EXTINF:") && !altered {
				altered = true;
				return ALTERED_EXTINF.to_owned();
			}
			match generation {
				Some(n) if !line.is_empty() && !line.starts_with('#') => {
					let joiner = if line.contains('?') { '&' } else { '?' };
					format!("{line}{joiner}{GENERATION_QUERY}={n}")
				}
				_ => line.to_owned(),
			}
		})
		.collect();
	Bytes::from(lines.join("\n"))
}

/// 応答を返し終えていない要求を数える印。破棄 (応答を返した、または接続が切れて処理が捨てられた) で数を戻す。
struct InFlight(Arc<Shared>);

impl Drop for InFlight {
	fn drop(&mut self) {
		self.0.faults.lock().unwrap().in_flight -= 1;
	}
}

/// すべてのパスを受ける処理。
async fn handle(State(shared): State<Arc<Shared>>, uri: Uri, headers: HeaderMap) -> Response {
	shared.faults.lock().unwrap().in_flight += 1;
	let _in_flight = InFlight(Arc::clone(&shared));
	let path = uri.path().to_owned();
	let mut data = shared.files.lock().unwrap().get(&path).cloned();
	let is_playlist = path == shared.playlist_path;
	let is_segment = shared.segment_paths.contains(&path);
	let is_fresh = uri.query().is_some_and(|q| {
		q.split('&')
			.any(|pair| pair.split('=').next() == Some(GENERATION_QUERY))
	});
	let cookie = headers
		.get(header::COOKIE)
		.and_then(|v| v.to_str().ok())
		.map(str::to_owned);
	let (delay, redirect, forbidden, range, len, ignore_range, chunked) = {
		let mut faults = shared.faults.lock().unwrap();
		if is_playlist {
			faults.playlist_fetches += 1;
			let generation = faults.forbid_from.map(|_| faults.playlist_fetches);
			let alter = std::mem::take(&mut faults.alter_next_extinf);
			data = data.map(|text| served_playlist(&text, generation, alter));
		}
		let mut forbidden = false;
		if is_segment {
			if let Some(from) = faults.forbid_from {
				faults.segment_requests_since_forbid += 1;
				forbidden = faults.segment_requests_since_forbid >= from
					&& (!is_fresh || faults.forbid_fresh);
			}
		}
		if let Some(required) = faults.required_cookies.get(&path) {
			forbidden |= cookie.as_deref() != Some(required.as_str());
		}
		if is_fresh {
			if let Some(fresh) = faults.fresh_bodies.get(&path) {
				data = Some(fresh.clone());
			}
		}
		if !forbidden && data.is_some() {
			if faults.served_once.contains(&path) {
				if let Some(later) = faults.later_bodies.get(&path) {
					data = Some(later.clone());
				}
			} else {
				faults.served_once.insert(path.clone());
			}
		}
		let len = data.as_ref().map_or(0, |d| d.len() as u64);
		let range = headers
			.get(header::RANGE)
			.and_then(|v| v.to_str().ok())
			.and_then(|v| parse_range(v, len));
		faults.recorded.push(Recorded {
			path: path.clone(),
			query: uri.query().map(str::to_owned),
			range,
			cookie: cookie.clone(),
			at: SystemTime::now(),
		});
		let delay = if is_playlist {
			faults.delay + faults.playlist_delay
		} else {
			faults.delay
		};
		(
			delay,
			faults.redirects.get(&path).cloned(),
			forbidden,
			range,
			len,
			is_segment && faults.ignore_segment_range,
			faults.chunked_segments,
		)
	};
	if !delay.is_zero() {
		tokio::time::sleep(delay).await;
	}
	let error_status = shared
		.faults
		.lock()
		.unwrap()
		.error_statuses
		.get(&path)
		.copied();
	if let Some(status) = error_status {
		return Response::builder()
			.status(status)
			.body(Body::empty())
			.unwrap();
	}
	if forbidden {
		return Response::builder()
			.status(StatusCode::FORBIDDEN)
			.body(Body::empty())
			.unwrap();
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
	if ignore_range && chunked {
		shared.faults.lock().unwrap().body_bytes += len;
		let parts: Vec<Result<Bytes, std::io::Error>> = data
			.chunks(CHUNKED_PART_BYTES)
			.map(|part| Ok(Bytes::copy_from_slice(part)))
			.collect();
		return Response::builder()
			.status(StatusCode::OK)
			.body(Body::from_stream(futures::stream::iter(parts)))
			.unwrap();
	}
	if ignore_range {
		shared.faults.lock().unwrap().body_bytes += len;
		return Response::builder()
			.status(StatusCode::OK)
			.header(header::CONTENT_LENGTH, len)
			.body(Body::from(data))
			.unwrap();
	}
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
	if is_segment {
		shared.faults.lock().unwrap().body_bytes += slice.len() as u64;
	}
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
		let segment_paths: Vec<String> = playlist_text
			.lines()
			.filter(|line| !line.is_empty() && !line.starts_with('#'))
			.map(|line| format!("/{}", line.split('?').next().unwrap()))
			.collect();
		let shared = Arc::new(Shared {
			files: Mutex::new(files),
			faults: Mutex::new(Faults::default()),
			playlist_path: "/playlist.m3u8".to_owned(),
			segment_paths: segment_paths.clone(),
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

	/// 配信する一覧を、この配信の URL に直して読む。AES-128 の暗号化を受け付ける (暗号化の無い一覧は今までと同じ結果)。
	pub fn playlist(&self) -> HlsPlaylist {
		let text = self.file(&self.playlist_path);
		let text = std::str::from_utf8(&text).unwrap();
		parse_playlist(
			text,
			&self.playlist_url(),
			&self.policy(),
			TEST_MAX_SEGMENTS,
			Encryption::AllowAes128,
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

	/// 仕掛けた後の `n` 件目 (1 始まり) からの断片の要求のうち、古い URL (取り直しの回数の問い合わせが無いもの) を 403 にする。
	///
	/// - 以後に HTTP で返す一覧の断片の URL には `gen=<一覧の取得の数>` を足す (取り直した URL は 403 にしない)
	pub fn forbid_after(&self, n: usize) {
		let mut faults = self.shared.faults.lock().unwrap();
		faults.forbid_from = Some(n);
		faults.segment_requests_since_forbid = 0;
		faults.forbid_fresh = false;
	}

	/// `forbid_after` と同じだが、取り直した URL (`gen=<n>` 付き) も 403 にする (取り直しても直らない URL の試験に使う)。
	pub fn forbid_all_after(&self, n: usize) {
		self.forbid_after(n);
		self.shared.faults.lock().unwrap().forbid_fresh = true;
	}

	/// 一覧の応答だけを `delay` だけ遅らせる (全応答の遅れに足す)。
	pub fn set_playlist_delay(&self, delay: Duration) {
		self.shared.faults.lock().unwrap().playlist_delay = delay;
	}

	/// 応答を返し終えていない要求の数。
	pub fn in_flight(&self) -> usize {
		self.shared.faults.lock().unwrap().in_flight
	}

	/// 次に HTTP で返す一覧の 1 つ目の `EXTINF` を書き換える (1 回だけ)。
	pub fn alter_next_playlist_extinf(&self) {
		self.shared.faults.lock().unwrap().alter_next_extinf = true;
	}

	/// 断片への要求に、Range を無視して 200 で全体を返す (`Content-Length` 付き)。
	pub fn ignore_segment_ranges(&self) {
		self.shared.faults.lock().unwrap().ignore_segment_range = true;
	}

	/// 断片への要求に、Range を無視して 200 で全体を、`Content-Length` を付けずに chunked で返す
	/// (`so` の動画の配信元の形)。
	pub fn ignore_segment_ranges_chunked(&self) {
		let mut faults = self.shared.faults.lock().unwrap();
		faults.ignore_segment_range = true;
		faults.chunked_segments = true;
	}

	/// `path` への要求に `Cookie: <cookie>` を求め、違えば 403 を返す。
	pub fn require_cookie(&self, path: &str, cookie: &str) {
		self.shared
			.faults
			.lock()
			.unwrap()
			.required_cookies
			.insert(path.to_owned(), cookie.to_owned());
	}

	/// `path` への要求に、常に `status` の失敗を返す (Cookie などの判定より先。要求は記録する)。
	pub fn fail_path(&self, path: &str, status: u16) {
		self.shared
			.faults
			.lock()
			.unwrap()
			.error_statuses
			.insert(path.to_owned(), StatusCode::from_u16(status).unwrap());
	}

	/// `path` への 2 回目からの要求 (403 を除く) に `data` を返す (1 回しか使えない鍵の試験に使う)。
	pub fn change_after_first(&self, path: &str, data: Vec<u8>) {
		self.shared
			.faults
			.lock()
			.unwrap()
			.later_bodies
			.insert(path.to_owned(), Bytes::from(data));
	}

	/// `path` への取り直した URL (`gen=<n>` 付き) の要求に `data` を返す (取り直しで鍵と暗号文が替わる配信元の試験に使う)。
	pub fn replace_fresh_file(&self, path: &str, data: Vec<u8>) {
		self.shared
			.faults
			.lock()
			.unwrap()
			.fresh_bodies
			.insert(path.to_owned(), Bytes::from(data));
	}

	/// HTTP で返した一覧の数。
	pub fn playlist_fetches(&self) -> usize {
		self.shared.faults.lock().unwrap().playlist_fetches
	}

	/// 断片の本文として返したバイト数の合計 (206 の本文。中断された応答も返し始めた分を数える)。
	pub fn body_bytes_served(&self) -> u64 {
		self.shared.faults.lock().unwrap().body_bytes
	}

	/// 記録の `mark` 件目 (0 始まり) 以後に要求された断片の番号 (要求の順)。`mark` は `requests().len()` で取る。
	pub fn segments_requested_since(&self, mark: usize) -> Vec<usize> {
		self.requests()
			.into_iter()
			.skip(mark)
			.filter_map(|r| self.segment_paths.iter().position(|p| *p == r.path))
			.collect()
	}

	/// この配信の一覧の URL を返す `UrlRefresher`。
	pub fn fresh_refresher(&self) -> Arc<FreshRefresher> {
		self.slow_fresh_refresher(Duration::ZERO)
	}

	/// 応答の前に `delay` 待つ、この配信の一覧の URL を返す `UrlRefresher` (ワーカーの解決の遅さを真似る)。
	pub fn slow_fresh_refresher(&self, delay: Duration) -> Arc<FreshRefresher> {
		Arc::new(FreshRefresher {
			playlist_url: self.playlist_url().to_string(),
			calls: AtomicU32::new(0),
			delay,
			cookie: None,
		})
	}

	/// この配信の一覧の URL と `hls_cookie` (`cookie`) を返す `UrlRefresher`。
	pub fn fresh_refresher_with_cookie(&self, cookie: &str) -> Arc<FreshRefresher> {
		Arc::new(FreshRefresher {
			playlist_url: self.playlist_url().to_string(),
			calls: AtomicU32::new(0),
			delay: Duration::ZERO,
			cookie: Some(cookie.to_owned()),
		})
	}
}

/// 試験の SoundCloud の曲の解決結果。`url` は一覧の URL。
pub fn soundcloud_stream(playlist_url: &str) -> ResolvedStream {
	ResolvedStream {
		key: TrackKey(TEST_TRACK.to_owned()),
		title: "track".to_owned(),
		duration_s: Some(30),
		url: playlist_url.to_owned(),
		http_headers: BTreeMap::new(),
		filesize: 0,
		format_id: TEST_FORMAT_ID.to_owned(),
		expires_at: None,
		available_at: None,
		is_live: false,
		protocol: "m3u8_native".to_owned(),
		thumbnail: None,
		webpage_url: None,
		hls: None,
		hls_cookie: None,
	}
}

/// 一覧の URL を取り直しの結果として返す `UrlRefresher`。呼ばれた数を数える。
pub struct FreshRefresher {
	playlist_url: String,
	calls: AtomicU32,
	/// 応答の前に待つ時間
	delay: Duration,
	/// 解決結果の `hls_cookie`。None なら付けない
	cookie: Option<String>,
}

impl FreshRefresher {
	/// 呼ばれた数。
	pub fn calls(&self) -> u32 {
		self.calls.load(Ordering::SeqCst)
	}
}

#[async_trait]
impl UrlRefresher for FreshRefresher {
	/// 一覧の URL を持つ解決結果を返す。
	async fn refresh(
		&self,
		_key: &TrackKey,
		_format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		self.calls.fetch_add(1, Ordering::SeqCst);
		if !self.delay.is_zero() {
			tokio::time::sleep(self.delay).await;
		}
		let mut stream = soundcloud_stream(&self.playlist_url);
		stream.hls_cookie = self.cookie.as_deref().map(HlsCookie::from);
		Ok(stream)
	}
}

impl Drop for HlsServer {
	fn drop(&mut self) {
		self.task.abort();
	}
}

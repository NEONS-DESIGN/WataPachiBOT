//! SQLite のキャッシュを見てから WorkerClient に渡す `Resolver`。
//!
//! - キャッシュの読み書きの失敗は警告ログだけにして、ワーカーへの問い合わせは続ける
//!   (キャッシュは高速化の手段で、壊れていても再生できること)
//! - エラーはキャッシュしない。保存は成功した結果だけ
//! - 解決で動画が削除済み、非公開、地域制限と分かったら、その動画を指す検索のキャッシュを消す
//!   (同じ検索語で使えない動画を `search_days` の間返し続けないため)
//! - ワーカーが持ち時間で途中までにした一覧 (`truncated`) は、全件と扱わずに保存する
//! - 時刻は実時間。期限の判断は `expires_at` と `playback.url_refresh_margin_secs` で行う
//! - `expires_at` が不明 (None) の結果はキャッシュしない
//! - 応答の型は厳密に検査する。必須項目の欠落は `Worker(Internal)`、一覧の不正な要素
//!   (`id` が動画 ID の形でないものを含む) は捨てる
//! - `filesize` が無い応答は `StreamLength` で全長を取る。`available_at` が先なら、その時刻
//!   (今から `playback.available_wait_max_secs` までに抑える) まで待ってから取る。それまで URL は 403 で拒まれるため
//! - ミスのときのキャッシュの保存は切り離して行い、結果を待たずに返す。保存の失敗は警告ログだけにする
//! - `resolve_cache` を使う曲 (YouTube など) の同時の解決は 1 つにまとめる (`SingleFlight`。結果を使い回せるため)。
//!   ワーカーで実行中かの印 (`DispatchMark`) を要求に添え、実行中の先読みには利用者の要求も合流させる。
//!   SoundCloud とニコニコ動画の曲はまとめない (ニコニコ動画の鍵は解決ごとに 1 回しか取れないため)
//! - SoundCloud とニコニコ動画の曲は `resolve_cache` を読まず、書かない (一覧の URL が短い時間で切れ、目録も毎回作るため)。
//!   題名・長さ・画像の `track_meta` だけを書く。進んだ取得の MP3 (`https`) の結果も同じに扱う
//!
//! 呼び出し方:
//! ```ignore
//! let http = reqwest::Client::builder().build()?;
//! let length = Arc::new(HttpStreamLength::new(http.clone(), Duration::from_secs(cfg.playback.chunk_fetch_timeout_secs)));
//! let resolver = CachedResolver::new(pool, db.handles.clone(), length, cfg.cache, cfg.playback, loading_title);
//! let stream = resolver.resolve(&key, Priority::Interactive).await?;
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::{Map, Value};
use unicode_normalization::UnicodeNormalization;
use url::Url;

use crate::config::{CacheConfig, PlaybackConfig};
use crate::db::cache::SECS_PER_DAY;
use crate::db::{cache, now_secs, Connection, DbError, DbHandles, DbWriter};
use crate::domain::{
	is_niconico_video_id, is_video_id, HlsCookie, PlaylistMeta, Priority, ResolveError,
	ResolveErrorCode, ResolvedStream, TrackKey, TrackKind, TrackMeta, NICONICO_WATCH_PREFIX,
};
use crate::guild::query::{
	normalize_bandcamp_track, normalize_niconico_video, normalize_soundcloud_track,
};
use crate::resolver::pool::WorkerClient;
use crate::resolver::protocol::WorkerRequest;
use crate::resolver::single_flight::{DispatchMark, SingleFlight};
use crate::resolver::Resolver;

/// 動画 ID からワーカーへ渡す URL を作る接頭辞。YouTube 専用のため固定値にする。
const WATCH_URL_PREFIX: &str = "https://www.youtube.com/watch?v=";
/// 検索で取得する件数。先頭 1 件だけ使う。
const SEARCH_LIMIT: u32 = 1;
/// 全長の取得に使う Range ヘッダの値。先頭の 1 バイトだけを求め、応答の `Content-Range` から全長を読む。
const RANGE_FIRST_BYTE: &str = "bytes=0-0";
/// 解決でこのエラーを受けた動画は、検索のキャッシュから消す。設定を変えても結果が変わらない失敗に限る
/// (年齢制限は Cookie の更新で、回数制限と内部エラーは時間が経てば解決できることがあるため含めない)。
const UNAVAILABLE_CODES: [ResolveErrorCode; 3] = [
	ResolveErrorCode::NotFound,
	ResolveErrorCode::Private,
	ResolveErrorCode::GeoBlocked,
];
/// `https` 配信のプロトコル名。全長が要るのはこれだけ。
const HTTPS_PROTOCOL: &str = "https";
/// SoundCloud の曲の番号の形のホスト。曲の名前を持たない。
const SOUNDCLOUD_API_HOST: &str = "api-v2.soundcloud.com";
/// 曲のページの形のパスで、曲の名前にあたる区間の位置 (`/<利用者>/<曲>` の 2 つ目)。
const SOUNDCLOUD_TRACK_NAME_SEGMENT: usize = 1;
/// 浮動小数で正確に表せる整数の上限 (2^53)。
const MAX_EXACT_FLOAT_INT: f64 = 9_007_199_254_740_992.0;
/// 1 秒のミリ秒。
const MILLIS_PER_SEC: i64 = 1_000;

/// ストリームの全長 (バイト) を得る手段。`filesize` が無い応答の補完に使う。
///
/// 試験では偽実装を渡す。実装は `HttpStreamLength`。
#[async_trait]
pub trait StreamLength: Send + Sync {
	/// URL の全長を返す。
	///
	/// # 引数
	/// - `url`: ストリームの URL
	/// - `headers`: 取得時に付けるヘッダ
	///
	/// # 戻り値
	/// 全長 (バイト)
	///
	/// # エラー
	/// 取得失敗、タイムアウト、全長が読めない場合は `ResolveError::Worker` (`Internal`)
	async fn length(
		&self,
		url: &str,
		headers: &BTreeMap<String, String>,
	) -> Result<u64, ResolveError>;
}

/// `Range: bytes=0-0` を要求して `Content-Range` から全長を得る実装。
pub struct HttpStreamLength {
	client: reqwest::Client,
	timeout: Duration,
}

impl HttpStreamLength {
	/// 共有の HTTP クライアントで作る。
	///
	/// - クライアントはチャンクの取得と共有する (googlevideo への接続を使い回すため)
	/// - 上限はクライアントではなく、要求ごとに付ける
	///
	/// # 引数
	/// - `client`: 共有の HTTP クライアント
	/// - `timeout`: 1 回の要求全体の上限 (`playback.chunk_fetch_timeout_secs` を使う)
	///
	/// # 戻り値
	/// 全長を得る手段
	///
	/// # 例
	/// `let length = HttpStreamLength::new(http.clone(), Duration::from_secs(15));`
	pub fn new(client: reqwest::Client, timeout: Duration) -> Self {
		Self { client, timeout }
	}
}

/// 内部エラー (`Internal`) の `ResolveError` を作る。
///
/// # 引数
/// - `message`: エラーの説明 (利用者には見せず、ログに出る)
///
/// # 戻り値
/// `ResolveError::Worker { code: Internal, .. }`
///
/// # 例
/// `return Err(internal("Content-Length がありません"));`
fn internal(message: impl Into<String>) -> ResolveError {
	ResolveError::Worker {
		code: ResolveErrorCode::Internal,
		message: message.into(),
	}
}

/// `Content-Range` の値から全長を取り出す。
///
/// # 引数
/// - `value`: `bytes 0-0/12345` 形式の値
///
/// # 戻り値
/// 全長。全長が `*` (不明) や形式不正なら None
///
/// # 例
/// `assert_eq!(parse_content_range_total("bytes 0-0/12345"), Some(12345));`
pub fn parse_content_range_total(value: &str) -> Option<u64> {
	let (_, total) = value.trim().rsplit_once('/')?;
	total.trim().parse().ok()
}

#[async_trait]
impl StreamLength for HttpStreamLength {
	async fn length(
		&self,
		url: &str,
		headers: &BTreeMap<String, String>,
	) -> Result<u64, ResolveError> {
		let mut request = self.client.get(url).timeout(self.timeout);
		for (name, value) in headers {
			request = request.header(name, value);
		}
		let response = request
			.header(reqwest::header::RANGE, RANGE_FIRST_BYTE)
			.send()
			.await
			// URL には署名とクライアントの IP が入るため、エラーの文言から除く
			.map_err(|e| internal(format!("全長の取得に失敗しました: {}", e.without_url())))?;
		let status = response.status();
		if status == reqwest::StatusCode::PARTIAL_CONTENT {
			let total = response
				.headers()
				.get(reqwest::header::CONTENT_RANGE)
				.and_then(|v| v.to_str().ok())
				.and_then(parse_content_range_total);
			return total.ok_or_else(|| internal("Content-Range から全長を読めません"));
		}
		if status.is_success() {
			// Range を無視した 200。本文は読まずに捨て、Content-Length を全長とする
			return response
				.content_length()
				.ok_or_else(|| internal("Content-Length がありません"));
		}
		Err(internal(format!("全長の取得で HTTP {status}")))
	}
}

/// 全長を取る前に `available_at` まで待つ時間。
///
/// - `available_at` までは URL が 403 で拒まれるため、それまで待つ
/// - 待ちは `max` (`playback.available_wait_max_secs`) までに抑える。チャンクの最初の取得の待ちと同じ考え方
///
/// # 引数
/// - `available_at`: 解決結果の利用開始時刻 (UNIX 秒)。None は待たない
/// - `now_ms`: 今の時刻 (UNIX ミリ秒)
/// - `max`: 待つ時間の上限
///
/// # 戻り値
/// 待つ時間。過ぎていれば、または None なら ZERO
///
/// # 例
/// `assert_eq!(available_wait(Some(10), 9_000, Duration::from_secs(60)), Duration::from_secs(1));`
pub fn available_wait(available_at: Option<i64>, now_ms: i64, max: Duration) -> Duration {
	let Some(available_at) = available_at else {
		return Duration::ZERO;
	};
	let remaining = available_at
		.saturating_mul(MILLIS_PER_SEC)
		.saturating_sub(now_ms);
	u64::try_from(remaining)
		.map(Duration::from_millis)
		.unwrap_or(Duration::ZERO)
		.min(max)
}

/// 今の時刻 (UNIX ミリ秒)。時計が 1970 年より前なら 0。
///
/// # 例
/// `let wait = available_wait(stream.available_at, unix_millis_now(), max);`
fn unix_millis_now() -> i64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.ok()
		.and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
		.unwrap_or(0)
}

/// 検索語をキャッシュの鍵にそろえる。NFKC にして小文字化し、空白の連なりを 1 つの空白にまとめ、前後の空白を除く。
///
/// # 例
/// `assert_eq!(normalize_query("ＹＯＡＳＯＢＩ　 live"), "yoasobi live");`
pub fn normalize_query(query: &str) -> String {
	query
		.nfkc()
		.collect::<String>()
		.to_lowercase()
		.split_whitespace()
		.collect::<Vec<_>>()
		.join(" ")
}

/// 応答から取り出した解決結果 (全長の補完前)。
struct ParsedStream {
	title: String,
	duration_s: Option<u32>,
	url: String,
	http_headers: BTreeMap<String, String>,
	filesize: Option<u64>,
	format_id: String,
	expires_at: Option<i64>,
	available_at: Option<i64>,
	is_live: bool,
	protocol: String,
	thumbnail: Option<String>,
	webpage_url: Option<String>,
	hls_cookie: Option<HlsCookie>,
}

/// 応答の形が不正なときのエラー。ワーカーの `internal` と同じ扱い。
///
/// # 引数
/// - `what`: どこが不正かの説明
///
/// # 戻り値
/// `ResolveError::Worker { code: Internal, .. }`
///
/// # 例
/// `return Err(malformed("entries が配列ではありません"));`
fn malformed(what: impl std::fmt::Display) -> ResolveError {
	internal(format!("応答の形式が不正です: {what}"))
}

/// JSON の数を整数にする。整数値の浮動小数 (`1793000000.0`) も受け付ける。
///
/// # 引数
/// - `value`: JSON の値
///
/// # 戻り値
/// 整数。数でない、小数部がある、非有限、2^53 を超える浮動小数は `None`
///
/// # 例
/// `assert_eq!(as_integer(&json!(1793000000.0)), Some(1_793_000_000));`
fn as_integer(value: &Value) -> Option<i64> {
	if let Some(n) = value.as_i64() {
		return Some(n);
	}
	let f = value.as_f64()?;
	// 2^53 を超える値は浮動小数で正確に表せないので拒否する
	(f.is_finite() && f.fract() == 0.0 && f.abs() <= MAX_EXACT_FLOAT_INT).then_some(f as i64)
}

/// 任意の文字列の項目を借りて読む。連想配列は変えない。
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 文字列。項目が無い、または null なら `None`
///
/// # エラー
/// 文字列でない値なら `malformed` (`Internal`)
///
/// # 例
/// `let url = opt_str(&map, "url")?;`
fn opt_str<'a>(map: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, ResolveError> {
	match map.get(key) {
		None | Some(Value::Null) => Ok(None),
		Some(Value::String(text)) => Ok(Some(text)),
		Some(_) => Err(malformed(format!("{key} が文字列ではありません"))),
	}
}

/// 任意の文字列の項目を取り出す。複製を避けるため、項目は連想配列から除く。
///
/// - 同じ項目を後で読み直さないこと (取り出した後は無いものとして見える)
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 文字列。項目が無い、または null なら `None`
///
/// # エラー
/// 文字列でない値なら `malformed` (`Internal`)
///
/// # 例
/// `let title = take_string(&mut map, "title")?;`
fn take_string(map: &mut Map<String, Value>, key: &str) -> Result<Option<String>, ResolveError> {
	match map.remove(key) {
		None | Some(Value::Null) => Ok(None),
		Some(Value::String(text)) => Ok(Some(text)),
		Some(_) => Err(malformed(format!("{key} が文字列ではありません"))),
	}
}

/// 表示にだけ使う文字列の項目を取り出す。型が違っても解決を失敗にしない。項目は連想配列から除く。
///
/// - 文字列でない値 (数、連想配列など) は無いものとして扱い、debug に残す
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 文字列。項目が無い、null、または文字列でなければ `None`
///
/// # 例
/// `let thumbnail = take_lenient_string(&mut map, "thumbnail");`
fn take_lenient_string(map: &mut Map<String, Value>, key: &str) -> Option<String> {
	match map.remove(key) {
		None | Some(Value::Null) => None,
		Some(Value::String(text)) => Some(text),
		Some(_) => {
			tracing::debug!(key, "文字列でない項目を無視します");
			None
		}
	}
}

/// 必須の文字列の項目を取り出す。空文字列は無いものとして扱う。項目は連想配列から除く。
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 空でない文字列
///
/// # エラー
/// 無い、null、空、文字列でない値なら `malformed` (`Internal`)
///
/// # 例
/// `let url = take_required_string(&mut map, "url")?;`
fn take_required_string(map: &mut Map<String, Value>, key: &str) -> Result<String, ResolveError> {
	take_string(map, key)?
		.filter(|text| !text.is_empty())
		.ok_or_else(|| malformed(format!("{key} がありません")))
}

/// 任意の整数の項目を読む。整数値の浮動小数も受け付ける (`as_integer` と同じ)。
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 整数。項目が無い、または null なら `None`
///
/// # エラー
/// 整数として読めない値なら `malformed` (`Internal`)
///
/// # 例
/// `let expires_at = opt_integer(map, "expires_at")?;`
fn opt_integer(map: &Map<String, Value>, key: &str) -> Result<Option<i64>, ResolveError> {
	match map.get(key) {
		None | Some(Value::Null) => Ok(None),
		Some(value) => as_integer(value)
			.map(Some)
			.ok_or_else(|| malformed(format!("{key} が整数ではありません"))),
	}
}

/// 秒数の項目 (小数もある) を、四捨五入した整数秒で読む。`u32` を超える値は上限に丸める。
///
/// # 引数
/// - `map`: 応答の連想配列
/// - `key`: 項目名
///
/// # 戻り値
/// 整数秒。無い、null、負、非有限なら `None`
///
/// # エラー
/// 数でない値なら `malformed` (`Internal`)
///
/// # 例
/// `let duration_s = opt_secs(map, "duration")?;  // 212.6 なら Some(213)`
fn opt_secs(map: &Map<String, Value>, key: &str) -> Result<Option<u32>, ResolveError> {
	match map.get(key) {
		None | Some(Value::Null) => Ok(None),
		Some(value) => {
			let f = value
				.as_f64()
				.ok_or_else(|| malformed(format!("{key} が数ではありません")))?;
			Ok((f.is_finite() && f >= 0.0).then(|| f.round().min(f64::from(u32::MAX)) as u32))
		}
	}
}

/// resolve 応答を解釈する。
///
/// - `url` と `title` は必須。ライブ以外は `protocol` と `format_id` も必須
/// - 型が違う項目はエラー。null と欠落は同じ扱い
/// - 文字列は複製せずに応答から取り出す (ストリームの URL と HTTP ヘッダーは長い)
///
/// # 引数
/// - `value`: ワーカーの成功応答の `result`。消費する
///
/// # 戻り値
/// 解釈した結果 (全長の補完前)。`filesize` が 0 以下なら `None`
///
/// # エラー
/// 連想配列でない、必須項目の欠落、型の違いは `malformed` (`Internal`)
///
/// # 例
/// `let parsed = parse_stream(value)?;`
fn parse_stream(value: Value) -> Result<ParsedStream, ResolveError> {
	let Value::Object(mut map) = value else {
		return Err(malformed("resolve の result が連想配列ではありません"));
	};
	let is_live = match map.get("is_live") {
		None | Some(Value::Null) => false,
		Some(Value::Bool(b)) => *b,
		Some(_) => return Err(malformed("is_live が真偽値ではありません")),
	};
	let http_headers = match map.remove("http_headers") {
		None | Some(Value::Null) => BTreeMap::new(),
		Some(Value::Object(headers)) => headers
			.into_iter()
			.map(|(k, v)| match v {
				Value::String(text) => Ok((k, text)),
				_ => Err(malformed("http_headers の値が文字列ではありません")),
			})
			.collect::<Result<_, _>>()?,
		Some(_) => return Err(malformed("http_headers が連想配列ではありません")),
	};
	let (protocol, format_id) = if is_live {
		(
			take_string(&mut map, "protocol")?.unwrap_or_default(),
			take_string(&mut map, "format_id")?.unwrap_or_default(),
		)
	} else {
		(
			take_required_string(&mut map, "protocol")?,
			take_required_string(&mut map, "format_id")?,
		)
	};
	Ok(ParsedStream {
		title: take_required_string(&mut map, "title")?,
		duration_s: opt_secs(&map, "duration")?,
		url: take_required_string(&mut map, "url")?,
		http_headers,
		// 0 以下は不明として扱う
		filesize: opt_integer(&map, "filesize")?
			.and_then(|n| u64::try_from(n).ok().filter(|n| *n > 0)),
		format_id,
		expires_at: opt_integer(&map, "expires_at")?,
		available_at: opt_integer(&map, "available_at")?,
		is_live,
		protocol,
		thumbnail: take_lenient_string(&mut map, "thumbnail"),
		webpage_url: take_lenient_string(&mut map, "webpage_url"),
		hls_cookie: take_lenient_string(&mut map, "hls_cookie").map(HlsCookie::from),
	})
}

/// 一覧の要素の `url` から Bandcamp の曲の鍵を作る。
///
/// - 鍵にできるのは Bandcamp の曲の URL だけ。添付や直リンクの鍵は、ワーカーの応答から作らない
///
/// # 引数
/// - `map`: 一覧の要素
///
/// # 戻り値
/// 曲の鍵。`url` が無い、または Bandcamp の曲の URL でなければ None
///
/// # エラー
/// `url` が文字列でないとき `malformed` (`Internal`)
///
/// # 例
/// `let key = bandcamp_entry_key(&map)?;`
fn bandcamp_entry_key(map: &Map<String, Value>) -> Result<Option<TrackKey>, ResolveError> {
	let Some(text) = opt_str(map, "url")? else {
		return Ok(None);
	};
	let Ok(url) = Url::parse(text) else {
		return Ok(None);
	};
	Ok(normalize_bandcamp_track(&url))
}

/// SoundCloud の曲の鍵から、題名が分かるまで表示する仮の題名を作る。
///
/// - 曲のページの形 (`https://soundcloud.com/<利用者>/<曲>`) は URL の曲の名前の部分
/// - 曲の番号の形 (`https://api-v2.soundcloud.com/tracks/<番号>`) は名前を持たないので `loading`
///
/// # 引数
/// - `key`: SoundCloud の曲の鍵
/// - `loading`: 名前を取れない形に使う文面 (`play.title_loading`)
///
/// # 戻り値
/// 仮の題名
///
/// # 例
/// `let title = provisional_soundcloud_title(&key, "Loading title");`
pub fn provisional_soundcloud_title(key: &TrackKey, loading: &str) -> String {
	let Ok(url) = Url::parse(&key.0) else {
		return loading.to_owned();
	};
	if url
		.host_str()
		.is_some_and(|host| host == SOUNDCLOUD_API_HOST)
	{
		return loading.to_owned();
	}
	url.path_segments()
		.and_then(|mut segments| segments.nth(SOUNDCLOUD_TRACK_NAME_SEGMENT))
		.filter(|name| !name.is_empty())
		.map_or_else(|| loading.to_owned(), str::to_owned)
}

/// 一覧の要素を `TrackMeta` にする。
///
/// - SoundCloud の曲 (`url` が `normalize_soundcloud_track` を通る要素) だけ、題名が無くても受け付け、仮の題名で埋める
///
/// # 引数
/// - `value`: 一覧応答の `entries` の要素。消費する
/// - `loading`: SoundCloud の曲の仮の題名に使う文面
///
/// # 戻り値
/// 曲の情報。`title` が無ければ `id` を題名にする (SoundCloud は仮の題名)。サムネイルは持たない。
/// 鍵は動画 ID、または `url` が Bandcamp か SoundCloud の曲のときその正規化した URL
///
/// # エラー
/// 連想配列でない、`id` が無い、`id` が動画 ID の形でなく `url` も Bandcamp・SoundCloud の曲でない、型が違う項目は `malformed` (`Internal`)
///
/// # 例
/// `let track = parse_entry(json!({"id": "abcdefghijk", "title": "A", "duration": 1}), "Loading title")?;`
fn parse_entry(value: Value, loading: &str) -> Result<TrackMeta, ResolveError> {
	let Value::Object(mut map) = value else {
		return Err(malformed("要素が連想配列ではありません"));
	};
	let id = take_required_string(&mut map, "id")?;
	// ニコニコ動画の ID は 11 文字になりうる (YouTube の動画 ID と同じ形) ため、URL の判定を先にする
	let (key, provisional) = if let Some(key) = niconico_entry_key(&map)? {
		(key, None)
	} else if let Some(key) = niconico_id_key(&id) {
		// url の無い要素で、id がニコニコ動画の形 (sm + 9 桁は 11 文字) なら YouTube の鍵にしない
		(key, None)
	} else if is_video_id(&id) {
		(TrackKey(id.clone()), None)
	} else if let Some(key) = bandcamp_entry_key(&map)? {
		(key, None)
	} else if let Some(key) = soundcloud_entry_key(&map)? {
		let title = provisional_soundcloud_title(&key, loading);
		(key, Some(title))
	} else {
		return Err(malformed(format!("id が動画 ID の形ではありません: {id}")));
	};
	Ok(TrackMeta {
		title: take_string(&mut map, "title")?
			.or(provisional)
			.unwrap_or(id),
		key,
		duration_s: opt_secs(&map, "duration")?,
		thumbnail: None,
	})
}

/// 一覧の要素の `url` からニコニコ動画の動画の鍵を得る。
///
/// # 引数
/// - `map`: 一覧の要素
///
/// # 戻り値
/// `url` がニコニコ動画の動画なら正規化した鍵 (`https://www.nicovideo.jp/watch/<ID>`)。
/// `url` が無い、解釈できない、動画の形でないなら `None`
///
/// # エラー
/// `url` が文字列でない (`malformed`)
///
/// # 例
/// `let key = niconico_entry_key(&map)?;`
fn niconico_entry_key(map: &Map<String, Value>) -> Result<Option<TrackKey>, ResolveError> {
	let Some(text) = opt_str(map, "url")? else {
		return Ok(None);
	};
	let Ok(url) = Url::parse(text) else {
		return Ok(None);
	};
	Ok(normalize_niconico_video(&url))
}

/// 一覧の要素の `id` がニコニコ動画の動画 ID の形なら、その曲の鍵にそろえる。
///
/// # 引数
/// - `id`: 一覧の要素の `id`
///
/// # 戻り値
/// ニコニコ動画の鍵 (ID は小文字にする)。その形でなければ `None`
///
/// # 例
/// `let key = niconico_id_key("sm123456789");`
fn niconico_id_key(id: &str) -> Option<TrackKey> {
	let lower = id.to_ascii_lowercase();
	is_niconico_video_id(&lower).then(|| TrackKey(format!("{NICONICO_WATCH_PREFIX}{lower}")))
}

/// 一覧の要素の `url` から SoundCloud の曲の鍵を得る。
///
/// # 引数
/// - `map`: 一覧の要素
///
/// # 戻り値
/// `url` が SoundCloud の曲なら正規化した鍵。`url` が無い、解釈できない、曲でないなら `None`
///
/// # エラー
/// `url` が文字列でない (`malformed`)
///
/// # 例
/// `let key = soundcloud_entry_key(&map)?;`
fn soundcloud_entry_key(map: &Map<String, Value>) -> Result<Option<TrackKey>, ResolveError> {
	let Some(text) = opt_str(map, "url")? else {
		return Ok(None);
	};
	let Ok(url) = Url::parse(text) else {
		return Ok(None);
	};
	Ok(normalize_soundcloud_track(&url))
}

/// 解決結果を `resolve_cache` に書き、読む種類の曲か。
///
/// - SoundCloud とニコニコ動画の配信の URL は短い時間で切れ、目録も毎回作るため使わない (`track_meta` は書く)
///
/// # 引数
/// - `kind`: 曲の種類
///
/// # 戻り値
/// `resolve_cache` を使うなら true
///
/// # 例
/// `assert!(!uses_resolve_cache(TrackKind::Niconico));`
fn uses_resolve_cache(kind: TrackKind) -> bool {
	!matches!(kind, TrackKind::SoundCloud | TrackKind::Niconico)
}

/// 一覧応答を解釈した結果。
struct ParsedList {
	title: Option<String>,
	entries: Vec<TrackMeta>,
	/// 不正で捨てた要素の数。
	skipped: usize,
	/// ワーカーが持ち時間のうちに読み切れず、途中までにした一覧か。
	truncated: bool,
}

impl ParsedList {
	/// 全件を取得できたとは言えない一覧か。
	///
	/// - 捨てた要素がある、またはワーカーが途中までにした一覧は、件数が上限に満たなくても全件とは言えない
	///
	/// # 戻り値
	/// 全件と言えなければ真
	///
	/// # 例
	/// `let fetch_limit = if list.incomplete() { list.entries.len() } else { limit };`
	fn incomplete(&self) -> bool {
		self.skipped > 0 || self.truncated
	}
}

/// 一覧応答 (flat_playlist、search) を解釈する。
///
/// - 不正な要素は警告ログを出して捨てる
/// - `truncated` は任意の真偽値 (無い、null なら偽)
///
/// # 引数
/// - `value`: ワーカーの成功応答の `result`。消費する
/// - `loading`: SoundCloud の曲の仮の題名に使う文面
///
/// # 戻り値
/// 解釈した一覧
///
/// # エラー
/// 応答全体の形が違うとき (`malformed`、`Internal`)
///
/// # 例
/// `let list = parse_list(value, &self.loading_title)?;`
fn parse_list(value: Value, loading: &str) -> Result<ParsedList, ResolveError> {
	let Value::Object(mut map) = value else {
		return Err(malformed("一覧の result が連想配列ではありません"));
	};
	let title = take_string(&mut map, "title")?;
	let truncated = match map.get("truncated") {
		None | Some(Value::Null) => false,
		Some(Value::Bool(flag)) => *flag,
		Some(_) => return Err(malformed("truncated が真偽値ではありません")),
	};
	let raw = match map.remove("entries") {
		None | Some(Value::Null) => Vec::new(),
		Some(Value::Array(items)) => items,
		Some(_) => return Err(malformed("entries が配列ではありません")),
	};
	let mut entries = Vec::with_capacity(raw.len());
	let mut skipped = 0;
	for item in raw {
		match parse_entry(item, loading) {
			Ok(entry) => entries.push(entry),
			Err(e) => {
				skipped += 1;
				tracing::warn!("不正な一覧の要素を捨てます: {e}");
			}
		}
	}
	Ok(ParsedList {
		title,
		entries,
		skipped,
		truncated,
	})
}

/// キャッシュへの書き込み (保存と削除) を切り離して行う。結果は待たない。
///
/// - 解決の結果を返すのを DB の書き込みで遅らせないため、`tokio::spawn` で書く
/// - 失敗は `what` を添えて警告ログに出すだけにする (キャッシュは高速化の手段のため)
/// - 終了時に書き込みスレッドが閉じていれば `WriterClosed` の警告になる
/// - tokio のランタイムの中で呼ぶこと
///
/// # 引数
/// - `writer`: 書き込み先
/// - `what`: ログに出す書き込みの種類 (`ストリーム` など)
/// - `store`: 書き込み接続で行う処理
///
/// # 例
/// `store_detached(&self.db.writer, "検索", move |c| cache::put_search(c, &key, &meta, now_secs()));`
fn store_detached<F>(writer: &DbWriter, what: &'static str, store: F)
where
	F: FnOnce(&Connection) -> Result<(), DbError> + Send + 'static,
{
	let writer = writer.clone();
	tokio::spawn(async move {
		if let Err(e) = writer.run(store).await {
			tracing::warn!("{what}のキャッシュの書き込みに失敗: {e}");
		}
	});
}

/// 解決の失敗が、動画が使えないこと (削除済み、非公開、地域制限) を示すか。
///
/// # 引数
/// - `error`: 解決の失敗
///
/// # 戻り値
/// ワーカーの失敗で、コードが `UNAVAILABLE_CODES` のいずれかなら真
///
/// # 例
/// `if is_unavailable(&error) { /* 検索のキャッシュから消す */ }`
fn is_unavailable(error: &ResolveError) -> bool {
	matches!(error, ResolveError::Worker { code, .. } if UNAVAILABLE_CODES.contains(code))
}

/// キャッシュを持つ `Resolver`。
pub struct CachedResolver {
	client: Arc<dyn WorkerClient>,
	db: DbHandles,
	length: Arc<dyn StreamLength>,
	cache: CacheConfig,
	playback: PlaybackConfig,
	/// SoundCloud の曲の題名が分かるまでの仮の題名 (`play.title_loading`)
	loading_title: String,
	/// 処理中の解決 (同じ曲の同時の解決をまとめる)
	flights: SingleFlight<TrackKey, Result<ResolvedStream, ResolveError>>,
}

impl CachedResolver {
	/// 組み立てる。
	///
	/// # 引数
	/// - `client`: ワーカーへの要求の窓口 (通常は `WorkerPool`)
	/// - `db`: キャッシュの置き場
	/// - `length`: `filesize` が無い応答の補完手段
	/// - `cache`: `[cache]` の設定
	/// - `playback`: `[playback]` の設定
	/// - `loading_title`: SoundCloud の曲の題名が分かるまでの仮の題名 (`play.title_loading` の文面)
	pub fn new(
		client: Arc<dyn WorkerClient>,
		db: DbHandles,
		length: Arc<dyn StreamLength>,
		cache: CacheConfig,
		playback: PlaybackConfig,
		loading_title: String,
	) -> Self {
		Self {
			client,
			db,
			length,
			cache,
			playback,
			loading_title,
			flights: SingleFlight::new(),
		}
	}

	/// ワーカーに解決させ、全長を補完し、キャッシュの保存を切り離して始める。
	///
	/// - SoundCloud の曲は `resolve_cache` に書かず、`track_meta` だけを書く
	/// - 全長の補完が要り、`available_at` が先なら、その時刻 (上限は `playback.available_wait_max_secs`) まで待つ
	/// - ワーカーが動画を使えない (削除済み、非公開、地域制限) と返したら、その動画を指す検索のキャッシュの
	///   削除を切り離して始める。削除は待たない
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	/// - `priority`: 待ち行列の段
	/// - `dispatched`: Some なら、要求がワーカーで実行中かの印をプールに立てさせる (同時の解決をまとめるときに渡す)
	///
	/// # 戻り値
	/// 解決結果。`filesize` は常に埋まっている (長さの無いものは 0)
	///
	/// # エラー
	/// ワーカーの失敗、応答の不正、全長の取得失敗。キャッシュの書き込みは待たず、失敗は警告のみ
	///
	/// # 例
	/// `let stream = self.fetch_stream(&key, None, Priority::Interactive, None).await?;`
	async fn fetch_stream(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
		priority: Priority,
		dispatched: Option<DispatchMark>,
	) -> Result<ResolvedStream, ResolveError> {
		let is_youtube = key.kind() == TrackKind::YouTube;
		// YouTube 以外 (Bandcamp・SoundCloud) の鍵は URL そのもの
		let url = if is_youtube {
			format!("{WATCH_URL_PREFIX}{}", key.0)
		} else {
			key.0.clone()
		};
		let request = WorkerRequest::Resolve {
			url,
			format_id: format_id.map(str::to_string),
		};
		let submitted = match dispatched {
			Some(mark) => self.client.submit_tracked(request, priority, mark).await,
			None => self.client.submit(request, priority).await,
		};
		let value = match submitted {
			Ok(value) => value,
			Err(error) => {
				if is_youtube && is_unavailable(&error) {
					self.forget_searches_for(key);
				}
				return Err(error);
			}
		};
		let parsed = parse_stream(value)?;
		// 全長が要るのは https で配信されるもののみ。ライブと他のプロトコルは PipeInput になる
		let filesize = match parsed.filesize {
			Some(size) => size,
			None if !parsed.is_live && parsed.protocol == HTTPS_PROTOCOL => {
				let max = Duration::from_secs(self.playback.available_wait_max_secs);
				let wait = available_wait(parsed.available_at, unix_millis_now(), max);
				if !wait.is_zero() {
					tracing::info!(
						key = %key.0,
						wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
						"全長を取る前に available_at まで待ちます"
					);
					tokio::time::sleep(wait).await;
				}
				self.length
					.length(&parsed.url, &parsed.http_headers)
					.await?
			}
			None => 0,
		};
		let stream = ResolvedStream {
			key: key.clone(),
			title: parsed.title,
			duration_s: parsed.duration_s,
			url: parsed.url,
			http_headers: parsed.http_headers,
			filesize,
			format_id: parsed.format_id,
			// None は期限不明。保存せず、期限の確認も省く (403 を受けたときの refresh に任せる)
			expires_at: parsed.expires_at,
			available_at: parsed.available_at,
			is_live: parsed.is_live,
			protocol: parsed.protocol,
			thumbnail: parsed.thumbnail,
			webpage_url: parsed.webpage_url,
			hls: None,
			hls_cookie: parsed.hls_cookie,
		};
		let to_store = stream.clone();
		if !uses_resolve_cache(key.kind()) {
			store_detached(&self.db.writer, "曲の情報", move |c| {
				cache::put_track_meta(c, &to_store)
			});
		} else {
			store_detached(&self.db.writer, "ストリーム", move |c| {
				cache::put_stream(c, &to_store)
			});
		}
		Ok(stream)
	}

	/// 使えない動画を指す検索のキャッシュの削除を、切り離して始める。結果は待たない。
	///
	/// # 引数
	/// - `key`: 削除済み、非公開、地域制限と分かった動画の ID
	///
	/// # 例
	/// `self.forget_searches_for(&key);`
	fn forget_searches_for(&self, key: &TrackKey) {
		let id = key.clone();
		store_detached(&self.db.writer, "使えない動画の検索", move |c| {
			let removed = cache::delete_search_by_video(c, &id)?;
			if removed > 0 {
				tracing::info!(key = %id.0, removed, "使えない動画を指す検索のキャッシュを消しました");
			}
			Ok(())
		});
	}
}

#[async_trait]
impl Resolver for CachedResolver {
	async fn resolve(
		&self,
		key: &TrackKey,
		priority: Priority,
	) -> Result<ResolvedStream, ResolveError> {
		// SoundCloud とニコニコ動画の曲は resolve_cache を使わない (書かないので読んでも当たらず、読み取りの分だけ遅れる)
		if !uses_resolve_cache(key.kind()) {
			return self.fetch_stream(key, None, priority, None).await;
		}
		let id = key.clone();
		let margin = i64::try_from(self.playback.url_refresh_margin_secs).unwrap_or(i64::MAX);
		let hit = self
			.db
			.reader
			.read(move |c| cache::get_stream(c, &id, now_secs(), margin))
			.await;
		match hit {
			Ok(Some(stream)) => return Ok(stream),
			Ok(None) => {}
			Err(e) => tracing::warn!("ストリームのキャッシュ読み取りに失敗: {e}"),
		}
		self.flights
			.run(key.clone(), priority, |mark| {
				self.fetch_stream(key, None, priority, Some(mark))
			})
			.await
	}

	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.fetch_stream(key, format_id, Priority::Interactive, None)
			.await
	}

	async fn search(&self, query: &str, priority: Priority) -> Result<TrackMeta, ResolveError> {
		let key = normalize_query(query);
		let ttl = i64::from(self.cache.search_days).saturating_mul(SECS_PER_DAY);
		let lookup = key.clone();
		let hit = self
			.db
			.reader
			.read(move |c| cache::get_search(c, &lookup, now_secs(), ttl))
			.await;
		match hit {
			Ok(Some(meta)) => return Ok(meta),
			Ok(None) => {}
			Err(e) => tracing::warn!("検索のキャッシュ読み取りに失敗: {e}"),
		}
		let request = WorkerRequest::Search {
			query: query.to_string(),
			limit: SEARCH_LIMIT,
		};
		let value = self.client.submit(request, priority).await?;
		let meta = parse_list(value, &self.loading_title)?
			.entries
			.into_iter()
			.next()
			.ok_or_else(|| ResolveError::Worker {
				code: ResolveErrorCode::NotFound,
				message: "検索結果がありません".to_string(),
			})?;
		let to_store = meta.clone();
		store_detached(&self.db.writer, "検索", move |c| {
			cache::put_search(c, &key, &to_store, now_secs())
		});
		Ok(meta)
	}

	async fn flat_playlist(&self, url: &str, limit: u32) -> Result<PlaylistMeta, ResolveError> {
		let ttl = i64::try_from(self.cache.playlist_ttl_secs).unwrap_or(i64::MAX);
		let key = url.to_string();
		// 保存件数が limit に足りず、全件とも言えないキャッシュは None になり、取り直す
		let hit = self
			.db
			.reader
			.read(move |c| cache::get_playlist(c, &key, now_secs(), ttl, limit))
			.await;
		match hit {
			Ok(Some(meta)) => return Ok(meta),
			Ok(None) => {}
			Err(e) => tracing::warn!("プレイリストのキャッシュ読み取りに失敗: {e}"),
		}
		let request = WorkerRequest::FlatPlaylist {
			url: url.to_string(),
			limit,
		};
		let value = self.client.submit(request, Priority::Interactive).await?;
		let list = parse_list(value, &self.loading_title)?;
		// 捨てた要素がある、またはワーカーが途中までにした一覧は、件数が上限に満たなくても全件とは言えない。
		// 取得時の上限を保存件数に下げ、これより大きい limit では取り直させる
		let fetch_limit = if list.incomplete() {
			u32::try_from(list.entries.len()).unwrap_or(u32::MAX)
		} else {
			limit
		};
		if list.truncated {
			tracing::warn!(
				url,
				limit,
				received = list.entries.len(),
				"プレイリストを持ち時間のうちに読み切れず、途中までの一覧になりました"
			);
		}
		let meta = PlaylistMeta {
			title: list.title,
			entries: list.entries,
			truncated: list.truncated,
		};
		let to_store = meta.clone();
		let key = url.to_string();
		store_detached(&self.db.writer, "プレイリスト", move |c| {
			cache::put_playlist(c, &key, &to_store, fetch_limit, now_secs())
		});
		Ok(meta)
	}

	/// 待機中のワーカーを温める。ワーカーの窓口 (`WorkerClient::warm_idle`) へ渡す。
	///
	/// # 例
	/// `cached.warm_idle();`
	fn warm_idle(&self) {
		self.client.warm_idle();
	}
}

//! 音声ファイルの直リンクの解決。ワーカーを使わず Rust の中で完結する。
//!
//! - `Range: bytes=0-0` の GET 1 回で、到達できるか・Range に対応するか・全長・種類を確かめる
//! - 要求は `GuardedClient` を通し、LAN のアドレスと転送先を断る
//! - 本文は読まずに捨てる
//! - エラーの文言に URL を入れない (署名や利用者の情報が入るため)
//!
//! 呼び出し方:
//! ```ignore
//! let resolver = DirectResolver::new(client, config.direct.clone(), config.playback.clone(), db);
//! let stream = resolver.resolve_direct(&key).await?;
//! ```

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::header::{CONTENT_DISPOSITION, CONTENT_RANGE, CONTENT_TYPE, RANGE};
use reqwest::{StatusCode, Url};

use crate::config::{DirectConfig, PlaybackConfig};
use crate::db::DbHandles;
use crate::domain::{ResolveError, ResolveErrorCode, ResolvedStream, TrackKey};
use crate::net::guard::{blocked_cause, GuardError, GuardedClient};
use crate::resolver::cached::parse_content_range_total;

/// 解決結果の `format_id`。
const FORMAT_ID: &str = "direct";
/// 解決結果の `protocol`。
const PROTOCOL: &str = "https";
/// 先頭 1 バイトだけを求める Range。
const RANGE_FIRST_BYTE: &str = "bytes=0-0";
/// 音声ではない文書の型の接頭辞。
const DOCUMENT_TYPE_PREFIXES: [&str; 2] = ["text/", "image/"];
/// 音声ではない文書の型 (完全一致)。
const DOCUMENT_TYPES: [&str; 5] = [
	"application/json",
	"application/xml",
	"application/xhtml+xml",
	"application/javascript",
	"application/pdf",
];
/// 転送の回数が上限を超えたときの文言。
const MSG_TOO_MANY_REDIRECTS: &str = "転送が多すぎます";
/// RFC 5987 の `filename*` の値で、文字集合と言語と値を分ける区切り。
const EXT_VALUE_SEPARATOR: char = '\'';
/// 題名に使える文字集合 (`filename*` の先頭の指定)。
const EXT_VALUE_CHARSET: &str = "utf-8";

/// 音声ファイルの直リンクの解決器。
///
/// 呼び出し方:
/// ```ignore
/// let stream = DirectResolver::new(client, direct, playback, db).resolve_direct(&key).await?;
/// ```
pub struct DirectResolver {
	client: GuardedClient,
	config: DirectConfig,
	_playback: PlaybackConfig,
	_db: DbHandles,
}

impl DirectResolver {
	/// 解決器を作る。
	///
	/// # 引数
	/// - `client`: LAN のアドレスを断る HTTP の Client
	/// - `config`: `[direct]` の設定
	/// - `playback`: `[playback]` の設定
	/// - `db`: DB のハンドル
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `DirectResolver::new(client, direct, playback, db)`
	pub fn new(
		client: GuardedClient,
		config: DirectConfig,
		playback: PlaybackConfig,
		db: DbHandles,
	) -> Self {
		Self {
			client,
			config,
			_playback: playback,
			_db: db,
		}
	}

	/// 直リンクを解決する。
	///
	/// - `enabled` の確認 -> URL の確認 -> `Range: bytes=0-0` の GET -> 状態コード -> 種類 -> 題名の順
	///
	/// # 引数
	/// - `key`: 音声ファイルの URL を持つ識別子
	///
	/// # 戻り値
	/// `filesize` に全長が入った解決結果
	///
	/// # エラー
	/// - `DirectDisabled`: 設定で無効
	/// - `UnsupportedUrl`: URL の形が不正、http と https 以外、利用者名の付き
	/// - `Blocked`: LAN などのアドレス
	/// - `NoRange`: Range に対応しない、または全長が読めない
	/// - `NotFound` / `Private` / `Internal`: 状態コードによる
	/// - `NotAudio`: 文書の種類
	/// - `ResolveError::Timeout`: 確認の通信が上限を超えた
	///
	/// # 例
	/// `let stream = resolver.resolve_direct(&key).await?;`
	pub async fn resolve_direct(&self, key: &TrackKey) -> Result<ResolvedStream, ResolveError> {
		if !self.config.enabled {
			return Err(coded(
				ResolveErrorCode::DirectDisabled,
				"direct url disabled",
			));
		}
		let url = Url::parse(&key.0)
			.map_err(|_| coded(ResolveErrorCode::UnsupportedUrl, "invalid url"))?;
		let request = self
			.client
			.get(&url)
			.map_err(|e| guard_error(&url, e))?
			.header(RANGE, RANGE_FIRST_BYTE);
		let limit = Duration::from_secs(self.config.probe_timeout_secs);
		let response = tokio::time::timeout(limit, request.send())
			.await
			.map_err(|_| ResolveError::Timeout)?
			.map_err(|e| send_error(&url, e))?;

		let content_type = response
			.headers()
			.get(CONTENT_TYPE)
			.and_then(|v| v.to_str().ok());
		// Range を無視して 200 で返す貼り付けのページは、Range の誤りより先に種類で断る
		let is_body_status = matches!(
			response.status(),
			StatusCode::OK | StatusCode::PARTIAL_CONTENT
		);
		if is_body_status && content_type.is_some_and(is_document_type) {
			return Err(coded(ResolveErrorCode::NotAudio, "not an audio file"));
		}
		let total = match response.status() {
			StatusCode::PARTIAL_CONTENT => {
				let total = response
					.headers()
					.get(CONTENT_RANGE)
					.and_then(|v| v.to_str().ok())
					.and_then(parse_content_range_total)
					.ok_or_else(|| coded(ResolveErrorCode::NoRange, "no content length"))?;
				// 空のファイルは再生できない
				if total == 0 {
					return Err(coded(ResolveErrorCode::NotAudio, "empty file"));
				}
				total
			}
			StatusCode::OK => return Err(coded(ResolveErrorCode::NoRange, "range ignored")),
			StatusCode::NOT_FOUND | StatusCode::GONE => {
				return Err(coded(ResolveErrorCode::NotFound, "not found"))
			}
			StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
				return Err(coded(ResolveErrorCode::Private, "access denied"))
			}
			status => {
				return Err(coded(
					ResolveErrorCode::Internal,
					format!("unexpected status {}", status.as_u16()),
				))
			}
		};

		let disposition = response
			.headers()
			.get(CONTENT_DISPOSITION)
			.and_then(|v| v.to_str().ok());
		let title = title_from(disposition, &url);
		Ok(ResolvedStream {
			key: key.clone(),
			title,
			duration_s: None,
			url: key.0.clone(),
			http_headers: BTreeMap::new(),
			filesize: total,
			format_id: FORMAT_ID.to_owned(),
			expires_at: None,
			available_at: None,
			is_live: false,
			protocol: PROTOCOL.to_owned(),
		})
	}
}

/// 要求を作る前の確認の失敗を解決の誤りにする。断ったアドレスは WARN に出す。
///
/// # 引数
/// - `url`: 確認した URL
/// - `error`: 確認の失敗
///
/// # 戻り値
/// `Blocked` か `UnsupportedUrl` か `Internal` の誤り
///
/// # 例
/// `.map_err(|e| guard_error(&url, e))`
fn guard_error(url: &Url, error: GuardError) -> ResolveError {
	match error {
		GuardError::Blocked(ip) => {
			warn_blocked(url, &ip.to_string());
			coded(ResolveErrorCode::Blocked, "blocked address")
		}
		GuardError::NoAddress => coded(ResolveErrorCode::Blocked, "no usable address"),
		GuardError::Scheme | GuardError::Credentials => {
			coded(ResolveErrorCode::UnsupportedUrl, "unsupported url")
		}
		GuardError::Build(_) => coded(ResolveErrorCode::Internal, "client unavailable"),
	}
}

/// 送信の失敗を解決の誤りにする。URL は文言に含めない。
///
/// # 引数
/// - `url`: 要求した URL
/// - `error`: reqwest の失敗
///
/// # 戻り値
/// 断ったアドレスが原因なら `Blocked`、時間切れなら `Timeout`、他は `Internal`
///
/// # 例
/// `.map_err(|e| send_error(&url, e))`
fn send_error(url: &Url, error: reqwest::Error) -> ResolveError {
	if let Some(ip) = blocked_cause(&error) {
		warn_blocked(url, &ip.to_string());
		return coded(ResolveErrorCode::Blocked, "blocked address");
	}
	if error.is_timeout() {
		return ResolveError::Timeout;
	}
	if error.is_redirect() {
		return coded(ResolveErrorCode::UnsupportedUrl, MSG_TOO_MANY_REDIRECTS);
	}
	coded(
		ResolveErrorCode::Internal,
		format!("request failed: {}", error.without_url()),
	)
}

/// 符号付きの解決の誤りを作る。
///
/// # 引数
/// - `code`: 誤りの分類
/// - `message`: 文言 (URL を含めない)
///
/// # 戻り値
/// `ResolveError::Worker`
///
/// # 例
/// `coded(ResolveErrorCode::NotAudio, "not an audio file")`
fn coded(code: ResolveErrorCode, message: impl Into<String>) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.into(),
	}
}

/// 断った接続先をログに出す。URL のクエリは出さない。
///
/// # 引数
/// - `url`: 要求した URL
/// - `ip`: 断ったアドレス
///
/// # 例
/// `warn_blocked(&url, "192.168.0.10")`
fn warn_blocked(url: &Url, ip: &str) {
	tracing::warn!(
		host = url.host_str().unwrap_or(""),
		blocked_ip = ip,
		"直リンクの接続先を断った"
	);
}

/// 文書の型 (音声ではないと分かる型) かを返す。
///
/// # 引数
/// - `content_type`: `Content-Type` の値 (パラメータ付きでもよい)
///
/// # 戻り値
/// 文書の型なら true。`application/octet-stream` などは false
///
/// # 例
/// `assert!(is_document_type("text/html; charset=utf-8"));`
pub fn is_document_type(content_type: &str) -> bool {
	let essence = content_type
		.split(';')
		.next()
		.unwrap_or("")
		.trim()
		.to_ascii_lowercase();
	DOCUMENT_TYPE_PREFIXES
		.iter()
		.any(|prefix| essence.starts_with(prefix))
		|| DOCUMENT_TYPES.contains(&essence.as_str())
}

/// 曲の題名を決める。
///
/// - `Content-Disposition` の `filename*` -> `filename` -> URL のパスの最後の部分 -> ホストの順
///
/// # 引数
/// - `content_disposition`: `Content-Disposition` の値
/// - `url`: 要求した URL
///
/// # 戻り値
/// 題名 (空にならない。ホストも無ければ URL の全体)
///
/// # 例
/// `assert_eq!(title_from(None, &"https://a.test/x/My%20Song.mp3".parse()?), "My Song.mp3");`
pub fn title_from(content_disposition: Option<&str>, url: &Url) -> String {
	if let Some(name) = content_disposition.and_then(disposition_filename) {
		return name;
	}
	url.path_segments()
		.and_then(|mut segments| segments.next_back())
		.map(percent_decode)
		.filter(|name| !name.is_empty())
		.or_else(|| url.host_str().map(str::to_owned))
		.unwrap_or_else(|| url.as_str().to_owned())
}

/// `Content-Disposition` からファイル名を取り出す。`filename*` を `filename` より優先する。
///
/// # 引数
/// - `value`: ヘッダーの値
///
/// # 戻り値
/// 空でないファイル名。無ければ None
///
/// # 例
/// `disposition_filename("attachment; filename=\"a.mp3\"")` は `Some("a.mp3")`
fn disposition_filename(value: &str) -> Option<String> {
	let mut plain = None;
	let mut extended = None;
	for part in value.split(';').skip(1) {
		let Some((name, raw)) = part.split_once('=') else {
			continue;
		};
		let raw = raw.trim();
		match name.trim().to_ascii_lowercase().as_str() {
			"filename*" => extended = decode_ext_value(raw).and_then(|n| sanitize_name(&n)),
			"filename" => plain = sanitize_name(raw.trim_matches('"')),
			_ => {}
		}
	}
	extended.or(plain)
}

/// ファイル名を表示に使える形にする。
///
/// - `/` と `\` までの前の部分を捨てて基本名だけにし、制御文字を除く
///
/// # 引数
/// - `name`: ヘッダーから取り出したファイル名
///
/// # 戻り値
/// 整えた名前。空になれば None
///
/// # 例
/// `assert_eq!(sanitize_name("../../x.mp3"), Some("x.mp3".to_owned()));`
fn sanitize_name(name: &str) -> Option<String> {
	let base = name.rsplit(['/', '\\']).next().unwrap_or("");
	let cleaned: String = base.chars().filter(|c| !c.is_control()).collect();
	let cleaned = cleaned.trim().to_owned();
	(!cleaned.is_empty()).then_some(cleaned)
}

/// RFC 5987 の拡張値 (`UTF-8''%E6%9B%B2.flac`) を復号する。
///
/// # 引数
/// - `raw`: `文字集合'言語'符号化した値`
///
/// # 戻り値
/// 文字集合が UTF-8 で復号できれば文字列。それ以外は None
///
/// # 例
/// `decode_ext_value("UTF-8''%E6%9B%B2.flac")` は `Some("曲.flac")`
fn decode_ext_value(raw: &str) -> Option<String> {
	let mut parts = raw.trim_matches('"').splitn(3, EXT_VALUE_SEPARATOR);
	let charset = parts.next()?;
	let _language = parts.next()?;
	let encoded = parts.next()?;
	if !charset.eq_ignore_ascii_case(EXT_VALUE_CHARSET) {
		return None;
	}
	String::from_utf8(percent_decode_bytes(encoded)).ok()
}

/// パーセント符号を解く。UTF-8 として不正な部分は置き換え文字にする。
///
/// # 引数
/// - `text`: 符号化された文字列
///
/// # 戻り値
/// 復号した文字列
///
/// # 例
/// `assert_eq!(percent_decode("My%20Song"), "My Song");`
fn percent_decode(text: &str) -> String {
	String::from_utf8_lossy(&percent_decode_bytes(text)).into_owned()
}

/// パーセント符号をバイト列に解く。不正な符号はそのまま残す。
///
/// # 引数
/// - `text`: 符号化された文字列
///
/// # 戻り値
/// 復号したバイト列
///
/// # 例
/// `assert_eq!(percent_decode_bytes("%41"), b"A");`
fn percent_decode_bytes(text: &str) -> Vec<u8> {
	let bytes = text.as_bytes();
	let mut out = Vec::with_capacity(bytes.len());
	let mut i = 0;
	while i < bytes.len() {
		let decoded = (bytes[i] == b'%')
			.then(|| bytes.get(i + 1..i + 3))
			.flatten()
			.and_then(|pair| std::str::from_utf8(pair).ok())
			.and_then(|pair| u8::from_str_radix(pair, 16).ok());
		match decoded {
			Some(byte) => {
				out.push(byte);
				i += 3;
			}
			None => {
				out.push(bytes[i]);
				i += 1;
			}
		}
	}
	out
}

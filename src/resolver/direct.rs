//! 音声ファイルの直リンクと、Discord の添付ファイルの解決。ワーカーを使わず Rust の中で完結する。
//!
//! - 直リンクは `Range` の GET 1 回で、到達できるか・Range に対応するか・全長・種類を確かめる
//! - 添付は期限の近づくまでキャッシュの URL を使い、近づいたらメッセージを取り直して新しい URL を得る
//! - 要求は `GuardedClient` を通し、LAN のアドレスと転送先を断る。取り直した添付の URL も同じ確認を通す
//! - 本文は読まずに捨てる
//! - エラーの文言に URL を入れない (署名や利用者の情報が入るため)
//!
//! 呼び出し方:
//! ```ignore
//! let resolver = DirectResolver::new(client, direct, playback, db, attachments);
//! let stream = resolver.resolve_direct(&key).await?;
//! let stream = resolver.resolve_attachment(&key, false).await?;
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{CONTENT_DISPOSITION, CONTENT_RANGE, CONTENT_TYPE, RANGE};
use reqwest::{StatusCode, Url};

use crate::config::{DirectConfig, PlaybackConfig};
use crate::db::{cache, now_secs, DbHandles};
use crate::domain::{sanitize_title, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey};
use crate::gateway::attachments::{AttachmentSource, HistoryAccess};
use crate::net::guard::{blocked_cause, GuardError, GuardedClient};
use crate::resolver::cached::parse_content_range_total;

// 判定は直リンクと添付で共有するため domain に置き、ここからも使えるようにする
pub use crate::domain::{classify_type, TypeClass};

/// 解決結果の `format_id`。
const FORMAT_ID: &str = "direct";
/// 解決結果の `protocol`。
const PROTOCOL: &str = "https";
/// 取り直した添付の URL に求めるスキーム。
const ATTACHMENT_SCHEME: &str = "https";
/// 先頭の `SNIFF_BYTES` バイトだけを求める Range。
const RANGE_HEAD: &str = "bytes=0-15";
/// 型が不明なときの判定に読む先頭のバイト数の上限。
const SNIFF_BYTES: usize = 16;
/// 音声の入れ物の署名。各要素は (先頭からの位置, 一致すべきバイト列) で、すべて一致すれば合格。
const AUDIO_SIGNATURES: [&[(usize, &[u8])]; 6] = [
	&[(0, b"ID3")],
	&[(0, b"fLaC")],
	&[(0, b"OggS")],
	&[(0, b"RIFF"), (8, b"WAVE")],
	&[(4, b"ftyp")],
	&[(0, &[0x1A, 0x45, 0xDF, 0xA3])],
];
/// MPEG 音声のフレーム同期の先頭バイト。
const MPEG_SYNC_FIRST: u8 = 0xFF;
/// MPEG 音声のフレーム同期の 2 バイト目で見る上位 3 ビットの印。
const MPEG_SYNC_SECOND_MASK: u8 = 0xE0;
/// 転送の回数が上限を超えたときの文言。
const MSG_TOO_MANY_REDIRECTS: &str = "転送が多すぎます";
/// 設定で直リンクと添付の再生が無効なときの文言。
const MSG_DISABLED: &str = "direct url disabled";
/// 添付の識別子を分けられないときの文言。
const MSG_INVALID_ATTACHMENT_KEY: &str = "invalid attachment key";
/// メッセージの履歴を読む権限が無いときの文言。
const MSG_NO_HISTORY_PERMISSION: &str = "cannot read message history";
/// 取り直したメッセージに同じ添付が無いときの文言。
const MSG_ATTACHMENT_REMOVED: &str = "attachment removed";
/// 取り直した添付の大きさが前と違うときの文言。
const MSG_ATTACHMENT_SIZE_CHANGED: &str = "attachment size changed";
/// URL として読めないときの文言。
const MSG_INVALID_URL: &str = "invalid url";
/// 添付の URL が https でないときの文言。
const MSG_ATTACHMENT_NOT_HTTPS: &str = "attachment url is not https";
/// 音声のファイルでないときの文言。
const MSG_NOT_AUDIO: &str = "not an audio file";
/// 部分の応答に全長が無いときの文言。
const MSG_NO_CONTENT_LENGTH: &str = "no content length";
/// 空のファイルのときの文言。
const MSG_EMPTY_FILE: &str = "empty file";
/// Range の要求に全体の応答 (200) が返ったときの文言。
const MSG_RANGE_IGNORED: &str = "range ignored";
/// 想定外の状態コードのときの文言の頭。後ろに状態コードを付ける。
const MSG_UNEXPECTED_STATUS: &str = "unexpected status";
/// 接続先のアドレスを断ったときの文言。
const MSG_BLOCKED_ADDRESS: &str = "blocked address";
/// 使えるアドレスが無いときの文言。
const MSG_NO_USABLE_ADDRESS: &str = "no usable address";
/// スキームや認証情報で受け付けない URL のときの文言。
const MSG_UNSUPPORTED_URL: &str = "unsupported url";
/// HTTP の送信の準備ができないときの文言。
const MSG_CLIENT_UNAVAILABLE: &str = "client unavailable";
/// 送信に失敗したときの文言の頭。後ろに失敗の理由 (URL を除く) を付ける。
const MSG_REQUEST_FAILED: &str = "request failed";
/// RFC 5987 の `filename*` の値で、文字集合と言語と値を分ける区切り。
const EXT_VALUE_SEPARATOR: char = '\'';
/// 題名に使える文字集合 (`filename*` の先頭の指定)。
const EXT_VALUE_CHARSET: &str = "utf-8";

/// 期限を問わず前の行を読むときの `get_stream` の現在時刻 (どの期限より前)。
const ANY_EXPIRY_NOW: i64 = i64::MIN;
/// 期限を問わず前の行を読むときの `get_stream` の余裕。
const ANY_EXPIRY_MARGIN: i64 = 0;

/// 音声ファイルの直リンクと添付の解決器。
///
/// 呼び出し方:
/// ```ignore
/// let resolver = DirectResolver::new(client, direct, playback, db, attachments);
/// let stream = resolver.resolve_direct(&key).await?;
/// ```
pub struct DirectResolver {
	client: GuardedClient,
	config: DirectConfig,
	playback: PlaybackConfig,
	db: DbHandles,
	attachments: Arc<dyn AttachmentSource>,
}

/// 添付のキャッシュの読み取りの結果。
struct CachedAttachment {
	/// 期限までに余裕のある行 (`force` のときは読まない)
	fresh: Option<ResolvedStream>,
	/// 期限を問わない前の行。`fresh` が Some のときは読まない
	previous: Option<ResolvedStream>,
}

impl DirectResolver {
	/// 解決器を作る。
	///
	/// # 引数
	/// - `client`: LAN のアドレスを断る HTTP の Client
	/// - `config`: `[direct]` の設定
	/// - `playback`: `[playback]` の設定 (URL の期限の余裕を使う)
	/// - `db`: DB のハンドル (添付の URL のキャッシュ)
	/// - `attachments`: 添付のメッセージを取り直す窓口
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `DirectResolver::new(client, direct, playback, db, attachments)`
	pub fn new(
		client: GuardedClient,
		config: DirectConfig,
		playback: PlaybackConfig,
		db: DbHandles,
		attachments: Arc<dyn AttachmentSource>,
	) -> Self {
		Self {
			client,
			config,
			playback,
			db,
			attachments,
		}
	}

	/// 添付を解決する。
	///
	/// - `enabled` の確認 -> キャッシュ (`force` でなく、期限までに余裕があればそれを返す)
	///   -> 取り直す権限の確認 -> メッセージの取り直し -> 大きさと URL の確認 -> キャッシュへの書き込み
	/// - キャッシュの読み書きの失敗は WARN に残し、解決は続ける
	/// - 権限を確かめられないときは、権限が無いと決めつけず一時的な失敗にする (やり直しで直りうるため)
	///
	/// # 引数
	/// - `key`: 添付の識別子 (`discord:<チャンネル>/<メッセージ>/<添付>`)
	/// - `force`: true ならキャッシュを使わず取り直す (再生中に URL が拒まれたとき)
	///
	/// # 戻り値
	/// 添付の解決結果
	///
	/// # エラー
	/// - `DirectDisabled`: 設定で無効
	/// - `UnsupportedUrl`: 添付の識別子でない、取り直した URL が解釈できない、https でない
	/// - `NoHistoryPermission`: 取り直す権限が無い (このときは Discord に要求しない)
	/// - `AttachmentGone`: メッセージか添付が消えている、添付の大きさが前と違う (別のファイル)
	/// - `Internal`: 他の取り直しの失敗
	/// - `Blocked`: 取り直した URL が LAN などのアドレス
	/// - `ResolveError::Unavailable`: 取り直す権限を確かめられない (このときは Discord に要求しない)
	/// - `ResolveError::Timeout`: 取り直しが `discord_fetch_timeout_secs` を過ぎた
	///
	/// # 例
	/// `let stream = resolver.resolve_attachment(&key, false).await?;`
	pub async fn resolve_attachment(
		&self,
		key: &TrackKey,
		force: bool,
	) -> Result<ResolvedStream, ResolveError> {
		if !self.config.enabled {
			return Err(coded(ResolveErrorCode::DirectDisabled, MSG_DISABLED));
		}
		let parts = key
			.attachment_parts()
			.ok_or_else(|| coded(ResolveErrorCode::UnsupportedUrl, MSG_INVALID_ATTACHMENT_KEY))?;
		let cached = self.read_attachment_cache(key, force).await;
		if let Some(stream) = cached.fresh {
			return Ok(stream);
		}
		match self.attachments.history_access(parts.channel).await {
			HistoryAccess::Allowed => {}
			HistoryAccess::Denied => {
				return Err(coded(
					ResolveErrorCode::NoHistoryPermission,
					MSG_NO_HISTORY_PERMISSION,
				));
			}
			HistoryAccess::Unknown => return Err(ResolveError::Unavailable),
		}
		let limit = Duration::from_secs(self.config.discord_fetch_timeout_secs);
		let fetched = tokio::time::timeout(limit, self.attachments.fetch(&parts))
			.await
			.map_err(|_| ResolveError::Timeout)??;
		if fetched.id != parts.attachment {
			return Err(coded(
				ResolveErrorCode::AttachmentGone,
				MSG_ATTACHMENT_REMOVED,
			));
		}
		if let Some(previous) = &cached.previous {
			if previous.filesize != fetched.size {
				return Err(coded(
					ResolveErrorCode::AttachmentGone,
					MSG_ATTACHMENT_SIZE_CHANGED,
				));
			}
		}
		let url = Url::parse(&fetched.url)
			.map_err(|_| coded(ResolveErrorCode::UnsupportedUrl, MSG_INVALID_URL))?;
		// 確認役は http も通すため、添付の URL は https だけをここで受け付ける
		if url.scheme() != ATTACHMENT_SCHEME {
			return Err(coded(
				ResolveErrorCode::UnsupportedUrl,
				MSG_ATTACHMENT_NOT_HTTPS,
			));
		}
		self.client.check(&url).map_err(|e| guard_error(&url, e))?;

		let stream = fetched.to_stream();
		let row = stream.clone();
		if let Err(e) = self
			.db
			.writer
			.run(move |c| cache::put_stream(c, &row))
			.await
		{
			tracing::warn!(key = %key.log_label(), "添付のキャッシュの書き込みに失敗: {e}");
		}
		Ok(stream)
	}

	/// 添付のキャッシュを読む。
	///
	/// - `force` でなければ、期限までに `url_refresh_margin_secs` 以上の余裕のある行を探す
	/// - 無ければ、大きさの比べのために期限を問わず前の行を読む
	///
	/// # 引数
	/// - `key`: 添付の識別子
	/// - `force`: true なら余裕のある行を探さない
	///
	/// # 戻り値
	/// 読み取りの結果。読み取りに失敗したら WARN に残し、どちらも None
	///
	/// # 例
	/// `let cached = self.read_attachment_cache(key, force).await;`
	async fn read_attachment_cache(&self, key: &TrackKey, force: bool) -> CachedAttachment {
		let id = key.clone();
		let margin = i64::try_from(self.playback.url_refresh_margin_secs).unwrap_or(i64::MAX);
		let found = self
			.db
			.reader
			.read(move |c| {
				let fresh = if force {
					None
				} else {
					cache::get_stream(c, &id, now_secs(), margin)?
				};
				let previous = match fresh {
					Some(_) => None,
					None => cache::get_stream(c, &id, ANY_EXPIRY_NOW, ANY_EXPIRY_MARGIN)?,
				};
				Ok(CachedAttachment { fresh, previous })
			})
			.await;
		found.unwrap_or_else(|e| {
			tracing::warn!(key = %key.log_label(), "添付のキャッシュの読み取りに失敗: {e}");
			CachedAttachment {
				fresh: None,
				previous: None,
			}
		})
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
	/// - `DirectUnreachable`: 404・410・401・403・416・5xx などの状態コード、時間切れと断ったアドレス以外の通信の失敗
	/// - `NotAudio`: 文書の種類
	/// - `ResolveError::Timeout`: 確認の通信が上限を超えた
	///
	/// # 例
	/// `let stream = resolver.resolve_direct(&key).await?;`
	pub async fn resolve_direct(&self, key: &TrackKey) -> Result<ResolvedStream, ResolveError> {
		if !self.config.enabled {
			return Err(coded(ResolveErrorCode::DirectDisabled, MSG_DISABLED));
		}
		let url = Url::parse(&key.0)
			.map_err(|_| coded(ResolveErrorCode::UnsupportedUrl, MSG_INVALID_URL))?;
		let request = self
			.client
			.get(&url)
			.map_err(|e| guard_error(&url, e))?
			.header(RANGE, RANGE_HEAD);
		let limit = Duration::from_secs(self.config.probe_timeout_secs);
		let deadline = tokio::time::Instant::now() + limit;
		let mut response = tokio::time::timeout_at(deadline, request.send())
			.await
			.map_err(|_| ResolveError::Timeout)?
			.map_err(|e| send_error(&url, e))?;

		let class = classify_type(
			response
				.headers()
				.get(CONTENT_TYPE)
				.and_then(|v| v.to_str().ok()),
		);
		// Range を無視して 200 で返す貼り付けのページは、Range の誤りより先に種類で断る
		let is_body_status = matches!(
			response.status(),
			StatusCode::OK | StatusCode::PARTIAL_CONTENT
		);
		if is_body_status && class == TypeClass::Other {
			return Err(coded(ResolveErrorCode::NotAudio, MSG_NOT_AUDIO));
		}
		let total = match response.status() {
			StatusCode::PARTIAL_CONTENT => {
				let total = response
					.headers()
					.get(CONTENT_RANGE)
					.and_then(|v| v.to_str().ok())
					.and_then(parse_content_range_total)
					.ok_or_else(|| coded(ResolveErrorCode::NoRange, MSG_NO_CONTENT_LENGTH))?;
				// 空のファイルは再生できない
				if total == 0 {
					return Err(coded(ResolveErrorCode::NotAudio, MSG_EMPTY_FILE));
				}
				total
			}
			StatusCode::OK => return Err(coded(ResolveErrorCode::NoRange, MSG_RANGE_IGNORED)),
			status => {
				return Err(coded(
					ResolveErrorCode::DirectUnreachable,
					format!("{MSG_UNEXPECTED_STATUS} {}", status.as_u16()),
				))
			}
		};
		if class == TypeClass::Sniff {
			let head = tokio::time::timeout_at(deadline, read_head(&mut response))
				.await
				.map_err(|_| ResolveError::Timeout)?
				.map_err(|e| send_error(&url, e))?;
			if !has_audio_signature(&head) {
				return Err(coded(ResolveErrorCode::NotAudio, MSG_NOT_AUDIO));
			}
		}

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
			thumbnail: None,
			webpage_url: None,
			hls: None,
			hls_cookie: None,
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
			coded(ResolveErrorCode::Blocked, MSG_BLOCKED_ADDRESS)
		}
		GuardError::NoAddress => coded(ResolveErrorCode::Blocked, MSG_NO_USABLE_ADDRESS),
		GuardError::Scheme | GuardError::Credentials => {
			coded(ResolveErrorCode::UnsupportedUrl, MSG_UNSUPPORTED_URL)
		}
		GuardError::Build(_) => coded(ResolveErrorCode::Internal, MSG_CLIENT_UNAVAILABLE),
	}
}

/// 送信の失敗を解決の誤りにする。URL は文言に含めない。
///
/// # 引数
/// - `url`: 要求した URL
/// - `error`: reqwest の失敗
///
/// # 戻り値
/// 断ったアドレスが原因なら `Blocked`、時間切れなら `Timeout`、転送の上限なら `UnsupportedUrl`、
/// 他 (名前の解決の失敗、接続の拒否など) は `DirectUnreachable`
///
/// # 例
/// `.map_err(|e| send_error(&url, e))`
fn send_error(url: &Url, error: reqwest::Error) -> ResolveError {
	if let Some(ip) = blocked_cause(&error) {
		warn_blocked(url, &ip.to_string());
		return coded(ResolveErrorCode::Blocked, MSG_BLOCKED_ADDRESS);
	}
	if error.is_timeout() {
		return ResolveError::Timeout;
	}
	if error.is_redirect() {
		return coded(ResolveErrorCode::UnsupportedUrl, MSG_TOO_MANY_REDIRECTS);
	}
	coded(
		ResolveErrorCode::DirectUnreachable,
		format!("{MSG_REQUEST_FAILED}: {}", error.without_url()),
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
/// `coded(ResolveErrorCode::NotAudio, MSG_NOT_AUDIO)`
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

/// 先頭のバイトが音声の入れ物の署名に合うかを返す。
///
/// # 引数
/// - `head`: ファイルの先頭のバイト列
///
/// # 戻り値
/// ID3・MPEG 音声のフレーム同期・FLAC・Ogg・WAV・MP4 系・Matroska/WebM のどれかに合えば true
///
/// # 例
/// `assert!(has_audio_signature(b"fLaC\0\0\0\0"));`
pub fn has_audio_signature(head: &[u8]) -> bool {
	let sync = matches!(
		head,
		[MPEG_SYNC_FIRST, second, ..] if second & MPEG_SYNC_SECOND_MASK == MPEG_SYNC_SECOND_MASK
	);
	sync || AUDIO_SIGNATURES.iter().any(|parts| {
		parts.iter().all(|(offset, bytes)| {
			head.get(*offset..*offset + bytes.len())
				.is_some_and(|slice| slice == *bytes)
		})
	})
}

/// 応答の本文の先頭を `SNIFF_BYTES` バイトまで読む。それ以上は読まない。
///
/// # 引数
/// - `response`: 応答
///
/// # 戻り値
/// 読めたバイト列 (最大 `SNIFF_BYTES`)
///
/// # エラー
/// 本文の受信の失敗
///
/// # 例
/// `let head = read_head(&mut response).await?;`
async fn read_head(response: &mut reqwest::Response) -> Result<Vec<u8>, reqwest::Error> {
	let mut head = Vec::with_capacity(SNIFF_BYTES);
	while head.len() < SNIFF_BYTES {
		let Some(chunk) = response.chunk().await? else {
			break;
		};
		let room = SNIFF_BYTES - head.len();
		head.extend_from_slice(&chunk[..chunk.len().min(room)]);
	}
	Ok(head)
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
		.and_then(|segment| sanitize_name(&percent_decode(segment)))
		.or_else(|| url.host_str().map(str::to_owned))
		.unwrap_or_else(|| url.as_str().to_owned())
}

/// ヘッダーの値を、引用符の外の `;` で分ける。
///
/// - 引用符の中の `;` では切らない
/// - 引用符の中の `\"` は、次の 1 文字を飛ばすだけで扱う
///
/// # 引数
/// - `value`: ヘッダーの値
///
/// # 戻り値
/// 分けた各部分 (前後の空白は残す)
///
/// # 例
/// `split_params("a; b=\"c;d\"")` は `["a", " b=\"c;d\""]`
fn split_params(value: &str) -> Vec<&str> {
	let mut parts = Vec::new();
	let mut start = 0;
	let mut in_quotes = false;
	let mut escaped = false;
	for (i, c) in value.char_indices() {
		if escaped {
			escaped = false;
			continue;
		}
		match c {
			'\\' if in_quotes => escaped = true,
			'"' => in_quotes = !in_quotes,
			';' if !in_quotes => {
				parts.push(&value[start..i]);
				start = i + 1;
			}
			_ => {}
		}
	}
	parts.push(&value[start..]);
	parts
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
	for part in split_params(value).into_iter().skip(1) {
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
/// - `/` と `\` までの前の部分を捨てて基本名だけにし、`sanitize_title` で整える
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
	sanitize_title(name.rsplit(['/', '\\']).next().unwrap_or(""))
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
			.filter(|pair| pair.iter().all(u8::is_ascii_hexdigit))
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

#[cfg(test)]
mod tests {
	use super::*;

	/// 符号つきの 16 進を復号せず、正しい 16 進だけを復号する。
	#[test]
	fn percent_decode_rejects_signed_hex() {
		assert_eq!(percent_decode_bytes("100%+5.mp3"), b"100%+5.mp3");
		assert_eq!(percent_decode_bytes("%-1"), b"%-1");
		assert_eq!(percent_decode_bytes("%41%e3%81%82"), "Aあ".as_bytes());
		assert_eq!(percent_decode_bytes("a%4"), b"a%4");
	}

	/// 引用符の中の `;` で切らず、`filename*` を優先し、名前が無ければ None。
	#[test]
	fn disposition_keeps_semicolon_in_quotes() {
		assert_eq!(
			disposition_filename("attachment; filename=\"a;b.mp3\""),
			Some("a;b.mp3".to_owned())
		);
		assert_eq!(
			disposition_filename("attachment; filename*=UTF-8''%E6%9B%B2.mp3; filename=\"x.mp3\""),
			Some("曲.mp3".to_owned())
		);
		assert_eq!(disposition_filename("inline"), None);
	}

	/// 任意のバイト列を `%XX` に符号化して復号すると元に戻る。
	mod properties {
		use proptest::collection::vec;
		use proptest::prelude::*;

		use super::super::percent_decode_bytes;

		/// 試験の件数。
		const CASES: u32 = 256;
		/// 試験のバイト列の最大の長さ。
		const MAX_BYTES: usize = 256;

		proptest! {
			#![proptest_config(ProptestConfig::with_cases(CASES))]

			#[test]
			fn percent_decode_round_trip(bytes in vec(any::<u8>(), 0..=MAX_BYTES)) {
				let encoded: String = bytes.iter().map(|b| format!("%{b:02X}")).collect();
				prop_assert_eq!(percent_decode_bytes(&encoded), bytes);
			}
		}
	}
}

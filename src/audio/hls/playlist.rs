//! HLS の一覧 (m3u8) の読み取りと、要求を送ってよい URL の判定。
//!
//! - 受け付けるのは VOD の fMP4 の一覧だけ (`EXT-X-MAP` があり、暗号化と `EXT-X-BYTERANGE` が無い)
//! - 一覧の中の URL (初期化の断片と各断片) も `HostPolicy` で確かめ、外れたら要求を送らずに断る
//! - 一覧は外から来るため、断片の数を上限で抑え、本文の大きさも抑える

use std::fmt;
use std::time::Duration;

use reqwest::StatusCode;
use url::Url;

use super::{HlsError, RedactedUrl};
use crate::config::SoundCloudConfig;

/// 本番で一覧と断片に https を求めるか。試験は `HostPolicy::new(.., false)` を直接渡す。
const REQUIRE_HTTPS: bool = true;

/// 一覧の本文の大きさの上限 (バイト)。
/// - 断片の数の上限 (10000) と署名付きの URL の長さ (1 件 1KiB 未満) から余裕を見た値
const MAX_PLAYLIST_BYTES: usize = 16 * 1024 * 1024;

/// 一覧の先頭の行。
const TAG_HEADER: &str = "#EXTM3U";
/// 断片の長さ。
const TAG_INF: &str = "#EXTINF:";
/// 一覧の種類。
const TAG_PLAYLIST_TYPE: &str = "#EXT-X-PLAYLIST-TYPE:";
/// 一覧の終わり。
const TAG_ENDLIST: &str = "#EXT-X-ENDLIST";
/// 初期化の断片。
const TAG_MAP: &str = "#EXT-X-MAP:";
/// 暗号化の鍵。
const TAG_KEY: &str = "#EXT-X-KEY:";
/// 一覧全体の暗号化の鍵。
const TAG_SESSION_KEY: &str = "#EXT-X-SESSION-KEY:";
/// 断片の一部の範囲。
const TAG_BYTERANGE: &str = "#EXT-X-BYTERANGE";
/// 断片の並びの切れ目 (初期化の断片の切り替えなど)。
const TAG_DISCONTINUITY: &str = "#EXT-X-DISCONTINUITY";
/// 親の一覧 (画質ごとの一覧を指すもの)。
const TAG_STREAM_INF: &str = "#EXT-X-STREAM-INF:";
/// VOD の一覧の種類の値。
const PLAYLIST_TYPE_VOD: &str = "VOD";
/// 暗号化しない鍵の方式。
const KEY_METHOD_NONE: &str = "NONE";

/// 要求を送ってよい URL の判定。
///
/// - ホストは小文字にして、設定のホスト (小文字にしたもの) と完全に一致するものだけを許す
/// - `require_https` が true なら https で既定のポートのものだけを許す。本番は常に true
/// - 利用者名やパスワードを含む URL は許さない
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostPolicy {
	hosts: Vec<String>,
	require_https: bool,
}

impl HostPolicy {
	/// 許可のホストの一覧から作る。
	///
	/// # 引数
	/// - `hosts`: 許可のホスト (`soundcloud.segment_hosts`)。大文字が混じっていても小文字にして持つ
	/// - `require_https`: true なら https だけを許す。false は試験用で、http も許す
	///
	/// # 戻り値
	/// 判定の器
	///
	/// # 呼び出し例
	/// ```ignore
	/// let policy = HostPolicy::new(config.soundcloud.segment_hosts.clone(), true);
	/// ```
	pub fn new(hosts: Vec<String>, require_https: bool) -> Self {
		let hosts = hosts
			.into_iter()
			.map(|host| host.to_ascii_lowercase())
			.collect();
		Self {
			hosts,
			require_https,
		}
	}

	/// 本番の判定を設定から作る。目録を作るときと一覧を取り直すときで同じものを使う。
	///
	/// - ホストは `soundcloud.segment_hosts`、https だけを許す
	///
	/// # 引数
	/// - `config`: `[soundcloud]` の設定
	///
	/// # 戻り値
	/// 判定の器
	///
	/// # 呼び出し例
	/// ```ignore
	/// let policy = HostPolicy::from_soundcloud(&config.soundcloud);
	/// ```
	pub fn from_soundcloud(config: &SoundCloudConfig) -> Self {
		Self::new(config.segment_hosts.clone(), REQUIRE_HTTPS)
	}

	/// URL に要求を送ってよいか判定する。
	///
	/// # 引数
	/// - `url`: 判定する URL
	///
	/// # 戻り値
	/// 方式・ポート・利用者情報の条件を満たし、ホストが許可の一覧に完全一致すれば true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !policy.allows(&url) { return Err(HlsError::HostNotAllowed); }
	/// ```
	pub fn allows(&self, url: &Url) -> bool {
		let scheme_ok = match url.scheme() {
			"https" => url.port().is_none(),
			"http" => !self.require_https,
			_ => false,
		};
		if !scheme_ok || !url.username().is_empty() || url.password().is_some() {
			return false;
		}
		let Some(host) = url.host_str() else {
			return false;
		};
		// 許可のホストは小文字で持つため、大文字と小文字を区別せずに比べる (要求のたびに写しを作らない)
		self.hosts
			.iter()
			.any(|allowed| allowed.eq_ignore_ascii_case(host))
	}
}

/// 一覧の中の断片 1 件。
///
/// - 作れるのは `parse_playlist` (と `fetch_playlist`) だけ。URL は許可のホストのものに限られる
/// - `Debug` は URL の問い合わせ (署名) を伏せる
#[derive(Clone, PartialEq, Eq)]
pub struct PlaylistSegment {
	/// 断片の URL (署名を含む。ログに出さない)
	url: Url,
	/// `EXTINF` の長さ
	duration: Duration,
}

impl PlaylistSegment {
	/// 断片の URL (署名を含む。ログに出さない)。
	///
	/// # 呼び出し例
	/// `let url = segment.url();`
	pub fn url(&self) -> &Url {
		&self.url
	}

	/// `EXTINF` の長さ。
	///
	/// # 呼び出し例
	/// `let secs = segment.duration().as_secs_f64();`
	pub fn duration(&self) -> Duration {
		self.duration
	}

	/// URL と長さに分ける (URL を写さずに移すため)。
	///
	/// # 戻り値
	/// (URL, `EXTINF` の長さ)
	///
	/// # 呼び出し例
	/// `let (url, duration) = segment.into_parts();`
	pub fn into_parts(self) -> (Url, Duration) {
		(self.url, self.duration)
	}
}

impl fmt::Debug for PlaylistSegment {
	/// URL を問い合わせの無い形にして書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PlaylistSegment")
			.field("url", &RedactedUrl(&self.url))
			.field("duration", &self.duration)
			.finish()
	}
}

/// 読み取った一覧。
///
/// - 作れるのは `parse_playlist` (と `fetch_playlist`) だけ。中の URL はすべて許可のホストのもの
/// - `Debug` は URL の問い合わせ (署名) を伏せる
#[derive(Clone, PartialEq, Eq)]
pub struct HlsPlaylist {
	/// 初期化の断片 (`EXT-X-MAP`) の URL
	init_url: Url,
	/// 断片 (一覧の順)
	segments: Vec<PlaylistSegment>,
}

impl HlsPlaylist {
	/// 初期化の断片 (`EXT-X-MAP`) の URL。
	///
	/// # 呼び出し例
	/// `let init = playlist.init_url();`
	pub fn init_url(&self) -> &Url {
		&self.init_url
	}

	/// 断片 (一覧の順)。
	///
	/// # 呼び出し例
	/// `let count = playlist.segments().len();`
	pub fn segments(&self) -> &[PlaylistSegment] {
		&self.segments
	}

	/// 断片の一覧を取り出す (URL を写さずに移すため)。
	///
	/// # 呼び出し例
	/// `let segments = playlist.into_segments();`
	pub fn into_segments(self) -> Vec<PlaylistSegment> {
		self.segments
	}
}

impl fmt::Debug for HlsPlaylist {
	/// URL を問い合わせの無い形にして書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("HlsPlaylist")
			.field("init_url", &RedactedUrl(&self.init_url))
			.field("segments", &self.segments)
			.finish()
	}
}

/// 一覧の本文を読み、受け付ける形か確かめる。
///
/// - 相対の URL は `base` を起点に直す
/// - `EXT-X-KEY` は `METHOD=NONE` だけを許す
/// - 断片の数が `max_segments` を超えた時点で読むのをやめる (外から来る本文のため)
///
/// # 引数
/// - `text`: 一覧の本文
/// - `base`: 一覧の URL (相対の URL の起点)
/// - `policy`: 一覧の中の URL の判定
/// - `max_segments`: 断片の数の上限
///
/// # 戻り値
/// 初期化の断片と断片の一覧
///
/// # エラー
/// - `BadHeader`: 先頭が `#EXTM3U` でない
/// - `Encrypted`・`ByteRange`・`NotVod`・`MissingMap`・`TooManySegments`・`HostNotAllowed`: 名前のとおり
/// - `UnexpectedShape`: 親の一覧、切れ目、`EXTINF` の無い URL、長さの読めない `EXTINF`、`EXT-X-MAP` が 2 つ、断片が 0 件
///
/// # 呼び出し例
/// ```ignore
/// let playlist = parse_playlist(&text, &url, &policy, config.max_segments)?;
/// ```
pub fn parse_playlist(
	text: &str,
	base: &Url,
	policy: &HostPolicy,
	max_segments: u32,
) -> Result<HlsPlaylist, HlsError> {
	let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
	if lines.next() != Some(TAG_HEADER) {
		return Err(HlsError::BadHeader);
	}
	let mut is_vod = false;
	let mut has_end = false;
	let mut init_url: Option<Url> = None;
	let mut pending: Option<Duration> = None;
	let mut segments: Vec<PlaylistSegment> = Vec::new();
	for line in lines {
		if let Some(value) = line.strip_prefix(TAG_INF) {
			pending = Some(parse_extinf(value)?);
		} else if let Some(value) = line.strip_prefix(TAG_PLAYLIST_TYPE) {
			is_vod = value.trim() == PLAYLIST_TYPE_VOD;
		} else if line == TAG_ENDLIST {
			has_end = true;
		} else if let Some(value) = line.strip_prefix(TAG_MAP) {
			if init_url.is_some() {
				return Err(HlsError::UnexpectedShape("multiple EXT-X-MAP"));
			}
			if attribute(value, "BYTERANGE").is_some() {
				return Err(HlsError::ByteRange);
			}
			let uri = attribute(value, "URI").ok_or(HlsError::MissingMap)?;
			init_url = Some(resolve(base, &uri, policy)?);
		} else if let Some(value) = line
			.strip_prefix(TAG_KEY)
			.or_else(|| line.strip_prefix(TAG_SESSION_KEY))
		{
			if attribute(value, "METHOD").as_deref() != Some(KEY_METHOD_NONE) {
				return Err(HlsError::Encrypted);
			}
		} else if line.starts_with(TAG_BYTERANGE) {
			return Err(HlsError::ByteRange);
		} else if line.starts_with(TAG_DISCONTINUITY) {
			return Err(HlsError::UnexpectedShape("EXT-X-DISCONTINUITY"));
		} else if line.starts_with(TAG_STREAM_INF) {
			return Err(HlsError::UnexpectedShape("master playlist"));
		} else if line.starts_with('#') {
			// 使わない印 (EXT-X-VERSION、EXT-X-TARGETDURATION など) と注釈
		} else {
			let duration = pending
				.take()
				.ok_or(HlsError::UnexpectedShape("segment without EXTINF"))?;
			if segments.len() >= max_segments as usize {
				return Err(HlsError::TooManySegments);
			}
			segments.push(PlaylistSegment {
				url: resolve(base, line, policy)?,
				duration,
			});
		}
	}
	if !is_vod && !has_end {
		return Err(HlsError::NotVod);
	}
	let init_url = init_url.ok_or(HlsError::MissingMap)?;
	if segments.is_empty() {
		return Err(HlsError::UnexpectedShape("no segments"));
	}
	Ok(HlsPlaylist { init_url, segments })
}

/// 一覧を取り、`parse_playlist` で読む。転送はたどらない。
///
/// - 要求の前に `url` を `policy` で確かめる
/// - 渡す `client` は転送をたどらない設定 (`redirect::Policy::none()`) にする。
///   転送をたどる client で応答の URL が変わったときも `HostNotAllowed` で断る
/// - 送信から本文の読み終わりまでを `timeout` で包む
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 一覧の URL (署名を含む)
/// - `policy`: 一覧と一覧の中の URL の判定
/// - `max_segments`: 断片の数の上限
/// - `timeout`: 通信全体の上限時間
///
/// # 戻り値
/// 読み取った一覧
///
/// # エラー
/// - `HostNotAllowed`: `url` が許可の外、または転送された
/// - `Http`: 200 以外の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `Timeout`: `timeout` を過ぎた
/// - `UnexpectedShape`: 本文が大きすぎる、または UTF-8 でない
/// - そのほか `parse_playlist` のエラー
///
/// # 呼び出し例
/// ```ignore
/// let playlist = fetch_playlist(&client, &url, &policy, 2000, Duration::from_secs(15)).await?;
/// ```
pub async fn fetch_playlist(
	client: &reqwest::Client,
	url: &Url,
	policy: &HostPolicy,
	max_segments: u32,
	timeout: Duration,
) -> Result<HlsPlaylist, HlsError> {
	if !policy.allows(url) {
		return Err(HlsError::HostNotAllowed);
	}
	let fetch = async {
		let response = client
			.get(url.clone())
			.send()
			.await
			.map_err(HlsError::transport)?;
		if response.url() != url {
			return Err(HlsError::HostNotAllowed);
		}
		if response.status() != StatusCode::OK {
			return Err(HlsError::Http(response.status()));
		}
		read_body_limited(response, MAX_PLAYLIST_BYTES).await
	};
	let body = tokio::time::timeout(timeout, fetch)
		.await
		.map_err(|_| HlsError::Timeout)??;
	let text =
		String::from_utf8(body).map_err(|_| HlsError::UnexpectedShape("playlist not UTF-8"))?;
	parse_playlist(&text, url, policy, max_segments)
}

/// 応答の本文を `limit` バイトまで読む。
///
/// # 引数
/// - `response`: 応答
/// - `limit`: 本文の大きさの上限 (バイト)
///
/// # 戻り値
/// 本文
///
/// # エラー
/// - `Transport`: 受信の失敗
/// - `UnexpectedShape`: 本文が `limit` を超えた
///
/// # 呼び出し例
/// ```ignore
/// let body = read_body_limited(response, 1024).await?;
/// ```
pub(crate) async fn read_body_limited(
	mut response: reqwest::Response,
	limit: usize,
) -> Result<Vec<u8>, HlsError> {
	if response
		.content_length()
		.is_some_and(|len| len > limit as u64)
	{
		return Err(HlsError::UnexpectedShape("response body too large"));
	}
	let mut body = Vec::new();
	while let Some(chunk) = response.chunk().await.map_err(HlsError::transport)? {
		if body.len() + chunk.len() > limit {
			return Err(HlsError::UnexpectedShape("response body too large"));
		}
		body.extend_from_slice(&chunk);
	}
	Ok(body)
}

/// `EXTINF` の値 (`<秒>,<題名>`) から長さを読む。
///
/// # 引数
/// - `value`: `#EXTINF:` の後ろ
///
/// # 戻り値
/// 断片の長さ
///
/// # エラー
/// 秒が読めない、負、有限でないとき `UnexpectedShape`。
///
/// # 呼び出し例
/// `let d = parse_extinf("2.020136,")?;`
fn parse_extinf(value: &str) -> Result<Duration, HlsError> {
	let seconds = value.split(',').next().unwrap_or_default().trim();
	seconds
		.parse::<f64>()
		.ok()
		.and_then(|secs| Duration::try_from_secs_f64(secs).ok())
		.ok_or(HlsError::UnexpectedShape("invalid EXTINF"))
}

/// 属性の並び (`KEY=VALUE,KEY="VALUE"`) から 1 つの値を取り出す。引用符は外す。
///
/// - 引用符の中の `,` は区切りとして扱わない
/// - 名前は大文字と小文字を区別する (HLS の決まりどおり)
///
/// # 引数
/// - `list`: 印の `:` の後ろ
/// - `name`: 属性の名前
///
/// # 戻り値
/// 値。無ければ None
///
/// # 呼び出し例
/// `assert_eq!(attribute("METHOD=NONE", "METHOD").as_deref(), Some("NONE"));`
fn attribute(list: &str, name: &str) -> Option<String> {
	let mut rest = list;
	while !rest.is_empty() {
		let (key, after) = rest.split_once('=')?;
		let (value, next) = if let Some(quoted) = after.strip_prefix('"') {
			let end = quoted.find('"')?;
			let next = quoted[end + 1..].trim_start_matches(',');
			(&quoted[..end], next)
		} else {
			match after.split_once(',') {
				Some((value, next)) => (value, next),
				None => (after, ""),
			}
		};
		if key.trim() == name {
			return Some(value.to_owned());
		}
		rest = next;
	}
	None
}

/// 一覧の中の URL を `base` を起点に直し、`policy` で確かめる。
///
/// # 引数
/// - `base`: 一覧の URL
/// - `reference`: 一覧の中の URL (相対でもよい)
/// - `policy`: URL の判定
///
/// # 戻り値
/// 絶対の URL
///
/// # エラー
/// 直せない、または許可の外なら `HostNotAllowed`。
///
/// # 呼び出し例
/// `let url = resolve(&base, "seg000.m4s", &policy)?;`
fn resolve(base: &Url, reference: &str, policy: &HostPolicy) -> Result<Url, HlsError> {
	let url = base.join(reference).map_err(|_| HlsError::HostNotAllowed)?;
	if policy.allows(&url) {
		Ok(url)
	} else {
		Err(HlsError::HostNotAllowed)
	}
}

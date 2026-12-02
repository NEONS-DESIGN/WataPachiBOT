//! HLS の一覧 (m3u8) の読み取りと、要求を送ってよい URL の判定。
//!
//! - 受け付けるのは VOD の fMP4 の一覧だけ (`EXT-X-MAP` があり、`EXT-X-BYTERANGE` が無い)
//! - 暗号化は `Encryption::AllowAes128` のときだけ、`EXT-X-MAP` の後に置いた 1 つの `METHOD=AES-128` を受け付ける。
//!   `Encryption::Reject` (SoundCloud) は `METHOD=NONE` 以外をすべて断る
//! - 一覧の中の URL (初期化の断片・鍵・各断片) も `HostPolicy` で確かめ、外れたら要求を送らずに断る
//! - 一覧は外から来るため、断片の数を上限で抑え、本文の大きさも抑える

use std::fmt;
use std::time::Duration;

use reqwest::StatusCode;
use url::Url;

use super::crypto::AES_BLOCK_BYTES;
use super::{cookie_header, with_cookie, HlsError, RedactedUrl};
use crate::config::HlsSourceConfig;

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
/// 区切りの番号 (使わない印。`TAG_DISCONTINUITY` で始まるが断らない)。
const TAG_DISCONTINUITY_SEQUENCE: &str = "#EXT-X-DISCONTINUITY-SEQUENCE:";
/// 親の一覧 (画質ごとの一覧を指すもの)。
const TAG_STREAM_INF: &str = "#EXT-X-STREAM-INF:";
/// VOD の一覧の種類の値。
const PLAYLIST_TYPE_VOD: &str = "VOD";
/// 断片の番号の始まり。
const TAG_MEDIA_SEQUENCE: &str = "#EXT-X-MEDIA-SEQUENCE:";
/// 暗号化しない鍵の方式。
const KEY_METHOD_NONE: &str = "NONE";
/// 断片を丸ごと AES-128-CBC で暗号化する鍵の方式。
const KEY_METHOD_AES_128: &str = "AES-128";
/// 受け付ける鍵の形式 (鍵の URL が鍵の 16 バイトをそのまま返す形)。
const KEY_FORMAT_IDENTITY: &str = "identity";
/// `IV` の値の前置き (大文字と小文字のどちらも受ける)。
const IV_HEX_PREFIXES: [&str; 2] = ["0x", "0X"];
/// 16 進の 1 桁の基数。
const HEX_RADIX: u32 = 16;
/// 16 進で 1 バイトを書く桁の数。
const HEX_DIGITS_PER_BYTE: usize = 2;

/// 一覧の暗号化の扱い。呼び出し側が配信元ごとに決める。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encryption {
	/// `METHOD=NONE` 以外の暗号化をすべて `Encrypted` で断る (SoundCloud)
	Reject,
	/// `EXT-X-MAP` の後に置いた 1 つの `METHOD=AES-128` (`KEYFORMAT` は無いか `identity`) を受け付ける (ニコニコ動画)
	AllowAes128,
}

/// 断片の復号に使う IV の決め方。
///
/// - `Debug` は値を伏せ、どちらの決め方かだけを書く
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum KeyIv {
	/// 一覧の `IV` の値。全断片で同じ値を使う
	Explicit([u8; AES_BLOCK_BYTES]),
	/// 断片の番号 (`EXT-X-MEDIA-SEQUENCE` からの連番) を 128 ビットのビッグエンディアンにした値
	Sequence,
}

impl fmt::Debug for KeyIv {
	/// 値を伏せて決め方だけを書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Explicit(_) => f.write_str("Explicit(…)"),
			Self::Sequence => f.write_str("Sequence"),
		}
	}
}

/// 一覧の `EXT-X-KEY` (AES-128) が指す鍵。
///
/// - 作れるのは `parse_playlist` (と `fetch_playlist`) だけ。鍵の URL は許可のホストのものに限られる
/// - `Debug` は鍵の URL を丸ごと伏せる (1 回しか使えない鍵の URL のため)
#[derive(Clone, PartialEq, Eq)]
pub struct HlsKeyRef {
	/// 鍵の URL (ログに出さない)
	uri: Url,
	/// IV の決め方
	iv: KeyIv,
}

impl HlsKeyRef {
	/// 鍵の URL (ログに出さない)。
	///
	/// # 呼び出し例
	/// `let key = fetch_key(&client, key_ref.uri(), &policy, cookie, timeout).await?;`
	pub fn uri(&self) -> &Url {
		&self.uri
	}

	/// IV の決め方。
	///
	/// # 呼び出し例
	/// `let cipher = SegmentCipher::new(key, key_ref.iv(), playlist.media_sequence());`
	pub fn iv(&self) -> KeyIv {
		self.iv
	}
}

impl fmt::Debug for HlsKeyRef {
	/// 鍵の URL を伏せて書く。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("HlsKeyRef")
			.field("uri", &"…")
			.field("iv", &self.iv)
			.finish()
	}
}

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

	/// 本番の判定を配信元の設定から作る。目録を作るときと一覧を取り直すときで同じものを使う。
	///
	/// - ホストは配信元の `segment_hosts`、https だけを許す
	///
	/// # 引数
	/// - `config`: 配信元 (`[soundcloud]`・`[niconico]`) の HLS の設定
	///
	/// # 戻り値
	/// 判定の器
	///
	/// # 呼び出し例
	/// ```ignore
	/// let policy = HostPolicy::from_source(&HlsSourceConfig::from(&config.soundcloud));
	/// ```
	pub fn from_source(config: &HlsSourceConfig) -> Self {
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
	/// AES-128 の鍵。暗号化の無い一覧では None
	key: Option<HlsKeyRef>,
	/// `EXT-X-MEDIA-SEQUENCE` の値 (無ければ 0)
	media_sequence: u64,
}

impl HlsPlaylist {
	/// AES-128 の鍵。暗号化の無い一覧では None。
	///
	/// # 呼び出し例
	/// `if let Some(key_ref) = playlist.key() { /* 鍵を 1 回だけ取る */ }`
	pub fn key(&self) -> Option<&HlsKeyRef> {
		self.key.as_ref()
	}

	/// `EXT-X-MEDIA-SEQUENCE` の値 (無ければ 0)。IV を断片の番号から決めるときの起点。
	///
	/// # 呼び出し例
	/// `let cipher = SegmentCipher::new(key, key_ref.iv(), playlist.media_sequence());`
	pub fn media_sequence(&self) -> u64 {
		self.media_sequence
	}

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
			.field("key", &self.key)
			.field("media_sequence", &self.media_sequence)
			.finish()
	}
}

/// 一覧を読む途中の状態のうち、`EXT-X-KEY` の判定に要るもの。
struct KeyContext<'a> {
	base: &'a Url,
	policy: &'a HostPolicy,
	encryption: Encryption,
	/// `EXT-X-MAP` を読み終えたか
	has_map: bool,
	/// 断片を 1 つ以上読んだか
	has_segments: bool,
}

/// `EXT-X-KEY` (または `EXT-X-SESSION-KEY`) の 1 行を読み、鍵の状態を更新する。
///
/// - `METHOD=NONE` は、AES-128 の鍵の後でなければ何もしない (鍵の後なら暗号化の切り替えとして断る)
/// - `METHOD=AES-128` は `Encryption::AllowAes128` で、`EXT-X-KEY` が 1 つだけ、`EXT-X-MAP` の後で最初の断片の前、
///   `KEYFORMAT` が無いか `identity`、`URI` がある、`IV` が無いか 32 桁の 16 進のときだけ受ける
///
/// # 引数
/// - `value`: 印の `:` の後ろ
/// - `is_session`: `EXT-X-SESSION-KEY` の行か
/// - `context`: 一覧の読み取りの状態
/// - `key`: 今までに読んだ鍵。受けたらここに入れる
///
/// # エラー
/// - `Encrypted`: 上の形から外れた暗号化
/// - `HostNotAllowed`: 鍵の URL が直せない、または許可の外
///
/// # 呼び出し例
/// `read_key_tag(value, false, &context, &mut key)?;`
fn read_key_tag(
	value: &str,
	is_session: bool,
	context: &KeyContext<'_>,
	key: &mut Option<HlsKeyRef>,
) -> Result<(), HlsError> {
	let method = attribute(value, "METHOD");
	match method.as_deref() {
		Some(KEY_METHOD_NONE) if key.is_none() => return Ok(()),
		Some(KEY_METHOD_AES_128) if context.encryption == Encryption::AllowAes128 => {}
		_ => return Err(HlsError::Encrypted),
	}
	if is_session || key.is_some() || !context.has_map || context.has_segments {
		return Err(HlsError::Encrypted);
	}
	if attribute(value, "KEYFORMAT").is_some_and(|format| format != KEY_FORMAT_IDENTITY) {
		return Err(HlsError::Encrypted);
	}
	let uri = attribute(value, "URI").ok_or(HlsError::Encrypted)?;
	let iv = match attribute(value, "IV") {
		Some(text) => KeyIv::Explicit(parse_iv(&text).ok_or(HlsError::Encrypted)?),
		None => KeyIv::Sequence,
	};
	let uri = resolve(context.base, &uri, context.policy)?;
	*key = Some(HlsKeyRef { uri, iv });
	Ok(())
}

/// `IV` の値 (`0x` と 32 桁の 16 進) を読む。
///
/// # 引数
/// - `text`: `IV=` の値
///
/// # 戻り値
/// 16 バイトの IV。形が違えば None
///
/// # 呼び出し例
/// `let iv = parse_iv("0x000102030405060708090A0B0C0D0E0F");`
fn parse_iv(text: &str) -> Option<[u8; AES_BLOCK_BYTES]> {
	let digits = IV_HEX_PREFIXES
		.iter()
		.find_map(|prefix| text.strip_prefix(prefix))?;
	// from_str_radix は先頭の `+` を受けるため、16 進の桁だけかを先に確かめる
	if digits.len() != AES_BLOCK_BYTES * HEX_DIGITS_PER_BYTE
		|| !digits.bytes().all(|digit| digit.is_ascii_hexdigit())
	{
		return None;
	}
	let mut iv = [0u8; AES_BLOCK_BYTES];
	for (byte, pair) in iv
		.iter_mut()
		.zip(digits.as_bytes().chunks(HEX_DIGITS_PER_BYTE))
	{
		let pair = std::str::from_utf8(pair).ok()?;
		*byte = u8::from_str_radix(pair, HEX_RADIX).ok()?;
	}
	Some(iv)
}

/// 一覧の本文を読み、受け付ける形か確かめる。
///
/// - 相対の URL は `base` を起点に直す
/// - `EXT-X-KEY` は、`Encryption::Reject` なら `METHOD=NONE` だけを許す。
///   `Encryption::AllowAes128` なら `EXT-X-MAP` の後で最初の断片の前の 1 つの `METHOD=AES-128` も許す
/// - 断片の数が `max_segments` を超えた時点で読むのをやめる (外から来る本文のため)
///
/// # 引数
/// - `text`: 一覧の本文
/// - `base`: 一覧の URL (相対の URL の起点)
/// - `policy`: 一覧の中の URL (初期化の断片・鍵・断片) の判定
/// - `max_segments`: 断片の数の上限
/// - `encryption`: 暗号化の扱い (SoundCloud は `Reject`、ニコニコ動画は `AllowAes128`)
///
/// # 戻り値
/// 初期化の断片、断片の一覧、鍵 (AES-128 のときだけ)、`EXT-X-MEDIA-SEQUENCE` の値
///
/// # エラー
/// - `BadHeader`: 先頭が `#EXTM3U` でない
/// - `Encrypted`: 受け付けない暗号化 (`Reject` の AES-128、`SAMPLE-AES`、鍵が 2 つ、`EXT-X-MAP` より前の鍵、
///   `identity` でない `KEYFORMAT`、`URI` の無い鍵、読めない `IV`、`EXT-X-SESSION-KEY`)
/// - `ByteRange`・`NotVod`・`MissingMap`・`TooManySegments`・`HostNotAllowed`: 名前のとおり (鍵の URL も確かめる)
/// - `UnexpectedShape`: 親の一覧、切れ目、`EXTINF` の無い URL、長さの読めない `EXTINF`、`EXT-X-MAP` が 2 つ、
///   読めない `EXT-X-MEDIA-SEQUENCE` (`AllowAes128` のときだけ。`Reject` では 0 のまま読み進める)、断片が 0 件
///
/// # 呼び出し例
/// ```ignore
/// let playlist = parse_playlist(&text, &url, &policy, config.max_segments, Encryption::Reject)?;
/// ```
pub fn parse_playlist(
	text: &str,
	base: &Url,
	policy: &HostPolicy,
	max_segments: u32,
	encryption: Encryption,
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
	let mut key: Option<HlsKeyRef> = None;
	let mut media_sequence: u64 = 0;
	for line in lines {
		if let Some(value) = line.strip_prefix(TAG_INF) {
			pending = Some(parse_extinf(value)?);
		} else if let Some(value) = line.strip_prefix(TAG_PLAYLIST_TYPE) {
			is_vod = value.trim() == PLAYLIST_TYPE_VOD;
		} else if line == TAG_ENDLIST {
			has_end = true;
		} else if let Some(value) = line.strip_prefix(TAG_MEDIA_SEQUENCE) {
			// 番号は IV を決めるときだけ使う。Reject (SoundCloud) は今までどおり読めなくても断らない
			match (value.trim().parse(), encryption) {
				(Ok(number), _) => media_sequence = number,
				(Err(_), Encryption::Reject) => {}
				(Err(_), Encryption::AllowAes128) => {
					return Err(HlsError::UnexpectedShape("invalid EXT-X-MEDIA-SEQUENCE"))
				}
			}
		} else if let Some(value) = line.strip_prefix(TAG_MAP) {
			if init_url.is_some() {
				return Err(HlsError::UnexpectedShape("multiple EXT-X-MAP"));
			}
			if attribute(value, "BYTERANGE").is_some() {
				return Err(HlsError::ByteRange);
			}
			let uri = attribute(value, "URI").ok_or(HlsError::MissingMap)?;
			init_url = Some(resolve(base, &uri, policy)?);
		} else if let Some((value, is_session)) = line
			.strip_prefix(TAG_KEY)
			.map(|value| (value, false))
			.or_else(|| {
				line.strip_prefix(TAG_SESSION_KEY)
					.map(|value| (value, true))
			}) {
			let context = KeyContext {
				base,
				policy,
				encryption,
				has_map: init_url.is_some(),
				has_segments: !segments.is_empty(),
			};
			read_key_tag(value, is_session, &context, &mut key)?;
		} else if line.starts_with(TAG_BYTERANGE) {
			return Err(HlsError::ByteRange);
		} else if line.starts_with(TAG_DISCONTINUITY)
			&& !line.starts_with(TAG_DISCONTINUITY_SEQUENCE)
		{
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
	Ok(HlsPlaylist {
		init_url,
		segments,
		key,
		media_sequence,
	})
}

/// 一覧を取り、`parse_playlist` で読む。転送はたどらない。
///
/// - 要求の前に `url` を `policy` で確かめる
/// - 渡す `client` は転送をたどらない設定 (`redirect::Policy::none()`) にする。
///   転送をたどる client で応答の URL が変わったときも `HostNotAllowed` で断る
/// - 送信から本文の読み終わりまでを `timeout` で包む
/// - `cookie` があれば `Cookie` の見出しに付ける (ニコニコ動画の `domand_bid`)
///
/// # 引数
/// - `client`: HTTP のクライアント
/// - `url`: 一覧の URL (署名を含む)
/// - `policy`: 一覧と一覧の中の URL の判定
/// - `max_segments`: 断片の数の上限
/// - `timeout`: 通信全体の上限時間
/// - `cookie`: `Cookie` の見出しの値 (ログに出さない)。SoundCloud は None
/// - `encryption`: 暗号化の扱い (SoundCloud は `Reject`、ニコニコ動画は `AllowAes128`)
///
/// # 戻り値
/// 読み取った一覧
///
/// # エラー
/// - `HostNotAllowed`: `url` が許可の外、または転送された
/// - `Http`: 200 以外の状態コード (3xx を含む)
/// - `Transport`: 送受信の失敗
/// - `Timeout`: `timeout` を過ぎた
/// - `UnexpectedShape`: 本文が大きすぎる、UTF-8 でない、`cookie` が見出しの値として使えない
/// - そのほか `parse_playlist` のエラー
///
/// # 呼び出し例
/// ```ignore
/// let timeout = Duration::from_secs(15);
/// let playlist = fetch_playlist(&client, &url, &policy, 2000, timeout, None, Encryption::Reject).await?;
/// ```
pub async fn fetch_playlist(
	client: &reqwest::Client,
	url: &Url,
	policy: &HostPolicy,
	max_segments: u32,
	timeout: Duration,
	cookie: Option<&str>,
	encryption: Encryption,
) -> Result<HlsPlaylist, HlsError> {
	if !policy.allows(url) {
		return Err(HlsError::HostNotAllowed);
	}
	let cookie = cookie_header(cookie)?;
	let fetch = async {
		let response = with_cookie(client.get(url.clone()), cookie.as_ref())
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
	parse_playlist(&text, url, policy, max_segments, encryption)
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

#[cfg(test)]
mod tests {
	use super::*;

	/// 一覧と鍵のホスト。
	const DELIVERY: &str = "delivery.domand.nicovideo.jp";
	/// 初期化の断片と断片のホスト。
	const ASSET: &str = "asset.domand.nicovideo.jp";
	/// 試験の IV (32 桁の 16 進)。
	const IV_HEX: &str = "2C88A1B2C3D4E5F60718293A4B5C6D7E";
	/// 試験の鍵の URL。
	const KEY_URL: &str = "https://delivery.domand.nicovideo.jp/hlsbid/x/keys/audio.key";

	/// ニコニコ動画の既定のホストを許す判定。
	fn policy() -> HostPolicy {
		HostPolicy::new(vec![DELIVERY.into(), ASSET.into()], true)
	}

	/// 一覧の URL。
	fn base() -> Url {
		Url::parse("https://delivery.domand.nicovideo.jp/hlsbid/x/playlists/audio.m3u8").unwrap()
	}

	/// 一覧を組む。`key_line` を `before_map` なら `EXT-X-MAP` の前、そうでなければ後に置く。
	fn playlist_with(key_lines: &[String], before_map: bool, sequence: Option<u64>) -> String {
		let mut text = String::from("#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-TARGETDURATION:6\n");
		if let Some(sequence) = sequence {
			text.push_str(&format!("#EXT-X-MEDIA-SEQUENCE:{sequence}\n"));
		}
		text.push_str("#EXT-X-PLAYLIST-TYPE:VOD\n");
		let map = format!("#EXT-X-MAP:URI=\"https://{ASSET}/x/init.cmfa?Policy=p\"\n");
		if !before_map {
			text.push_str(&map);
		}
		for line in key_lines {
			text.push_str(line);
			text.push('\n');
		}
		if before_map {
			text.push_str(&map);
		}
		for i in 1..=3 {
			text.push_str(&format!(
				"#EXTINF:6.000,\nhttps://{ASSET}/x/{i}.cmfa?Policy=p&Signature=s\n"
			));
		}
		text.push_str("#EXT-X-ENDLIST\n");
		text
	}

	/// 設計の制約の形の鍵の行。
	fn aes_line() -> String {
		format!("#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\",IV=0x{IV_HEX}")
	}

	/// AES-128 を受け付けて読む。
	fn parse_allowing(text: &str) -> Result<HlsPlaylist, HlsError> {
		parse_playlist(text, &base(), &policy(), 2000, Encryption::AllowAes128)
	}

	/// 一覧の `EXT-X-TARGETDURATION` の行の後に `lines` を足す。
	fn with_extra_lines(text: &str, lines: &[&str]) -> String {
		let extra: String = lines
			.iter()
			.map(|line| {
				format!(
					"{line}
"
				)
			})
			.collect();
		let anchor = "#EXT-X-TARGETDURATION:6
";
		assert!(text.contains(anchor), "足す先の行が一覧に無い");
		let result = text.replacen(anchor, &format!("{anchor}{extra}"), 1);
		assert!(result.contains(&extra), "足した行が一覧に入っていない");
		result
	}

	#[test]
	fn discontinuity_sequence_is_ignored() {
		// 区切りの番号・独立した断片・日時の印は使わない印として読み飛ばし、断片の数は変わらない
		let base_text = playlist_with(&[], false, None);
		let expected = parse_playlist(&base_text, &base(), &policy(), 2000, Encryption::Reject)
			.unwrap()
			.segments()
			.len();
		let text = with_extra_lines(
			&base_text,
			&[
				"#EXT-X-DISCONTINUITY-SEQUENCE:0",
				"#EXT-X-INDEPENDENT-SEGMENTS",
				"#EXT-X-PROGRAM-DATE-TIME:2026-01-01T00:00:00Z",
			],
		);
		let playlist = parse_playlist(&text, &base(), &policy(), 2000, Encryption::Reject).unwrap();
		assert_eq!(playlist.segments().len(), expected);
	}

	#[test]
	fn discontinuity_is_still_rejected() {
		// 区切りの印と、その印で始まる別の形は断る (SEQUENCE だけが読み飛ばせる)
		for line in [
			"#EXT-X-DISCONTINUITY",
			"#EXT-X-DISCONTINUITY:",
			"#EXT-X-DISCONTINUITYX",
		] {
			let text = with_extra_lines(&playlist_with(&[], false, None), &[line]);
			assert_eq!(
				parse_playlist(&text, &base(), &policy(), 2000, Encryption::Reject).unwrap_err(),
				HlsError::UnexpectedShape("EXT-X-DISCONTINUITY"),
				"{line}"
			);
		}
	}

	/// 暗号化を断る設定 (SoundCloud) で読む。
	fn parse_rejecting(text: &str) -> Result<HlsPlaylist, HlsError> {
		parse_playlist(text, &base(), &policy(), 2000, Encryption::Reject)
	}

	/// 暗号化の無い一覧の `EXT-X-MAP` の行。
	fn map_line() -> String {
		format!("#EXT-X-MAP:URI=\"https://{ASSET}/x/init.cmfa?Policy=p\"")
	}

	#[test]
	fn rejects_unexpected_shapes() {
		// 受け付けない形の一覧ごとに、返す誤りを並べる
		let plain = playlist_with(&[], false, None);
		let first_extinf = "#EXTINF:6.000,\n";
		let mut no_segments = plain.clone();
		for i in 1..=3 {
			no_segments = no_segments.replace(
				&format!("#EXTINF:6.000,\nhttps://{ASSET}/x/{i}.cmfa?Policy=p&Signature=s\n"),
				"",
			);
		}
		let with_extinf = |value: &str| plain.replacen(first_extinf, &format!("{value}\n"), 1);
		let cases: Vec<(&str, String, HlsError)> = vec![
			(
				"EXT-X-MAP が 2 つ",
				with_extra_lines(&plain, &[&map_line()]),
				HlsError::UnexpectedShape("multiple EXT-X-MAP"),
			),
			(
				"URI の無い EXT-X-MAP",
				plain.replace(&map_line(), "#EXT-X-MAP:X-OTHER=1"),
				HlsError::MissingMap,
			),
			(
				"BYTERANGE のある EXT-X-MAP",
				plain.replace(&map_line(), &format!("{},BYTERANGE=\"720@0\"", map_line())),
				HlsError::ByteRange,
			),
			(
				"EXTINF の無い断片",
				plain.replacen(first_extinf, "", 1),
				HlsError::UnexpectedShape("segment without EXTINF"),
			),
			(
				"断片 0 件",
				no_segments,
				HlsError::UnexpectedShape("no segments"),
			),
			(
				"負の EXTINF",
				with_extinf("#EXTINF:-1,"),
				HlsError::UnexpectedShape("invalid EXTINF"),
			),
			(
				"NaN の EXTINF",
				with_extinf("#EXTINF:nan,"),
				HlsError::UnexpectedShape("invalid EXTINF"),
			),
			(
				"無限の EXTINF",
				with_extinf("#EXTINF:inf,"),
				HlsError::UnexpectedShape("invalid EXTINF"),
			),
			(
				"空の EXTINF",
				with_extinf("#EXTINF:,"),
				HlsError::UnexpectedShape("invalid EXTINF"),
			),
			(
				"親の一覧",
				with_extra_lines(&plain, &["#EXT-X-STREAM-INF:BANDWIDTH=128000"]),
				HlsError::UnexpectedShape("master playlist"),
			),
		];
		// 置き換えが効いていなければ、元の一覧のまま通ってしまう
		assert!(parse_rejecting(&plain).is_ok());
		for (label, text, expected) in cases {
			assert_ne!(text, plain, "{label}: 一覧を書き換えていない");
			assert_eq!(parse_rejecting(&text).unwrap_err(), expected, "{label}");
		}
	}

	#[test]
	fn accepts_harmless_variants() {
		// 改行が CRLF、引用符の中の `,`、`,` の後の空白は、どれも元の一覧と同じに読む
		let plain = playlist_with(&[], false, None);
		let expected = parse_rejecting(&plain).unwrap();
		let crlf = parse_rejecting(&plain.replace('\n', "\r\n")).unwrap();
		assert_eq!(crlf.init_url(), expected.init_url());
		assert_eq!(crlf.segments(), expected.segments());

		let comma =
			parse_rejecting(&plain.replace(&map_line(), "#EXT-X-MAP:URI=\"a,b.mp4\"")).unwrap();
		assert_eq!(
			comma.init_url().as_str(),
			"https://delivery.domand.nicovideo.jp/hlsbid/x/playlists/a,b.mp4"
		);

		let spaced = plain
			.replace(
				&map_line(),
				&format!(
					"#EXT-X-MAP:X-OTHER=1, URI=\"https://{ASSET}/x/init.cmfa?Policy=p\", X-LAST=\"z\""
				),
			)
			.replace("#EXTINF:6.000,", "#EXTINF:6.000, title");
		let spaced = parse_rejecting(&spaced).unwrap();
		assert_eq!(spaced.init_url(), expected.init_url());
		assert_eq!(spaced.segments(), expected.segments());
	}

	#[test]
	fn aes_playlist_accepted() {
		let playlist = parse_allowing(&playlist_with(&[aes_line()], false, Some(1))).unwrap();
		let key = playlist.key().expect("鍵を読めていません");
		assert_eq!(key.uri().as_str(), KEY_URL);
		let expected: [u8; AES_BLOCK_BYTES] = [
			0x2C, 0x88, 0xA1, 0xB2, 0xC3, 0xD4, 0xE5, 0xF6, 0x07, 0x18, 0x29, 0x3A, 0x4B, 0x5C,
			0x6D, 0x7E,
		];
		assert_eq!(key.iv(), KeyIv::Explicit(expected));
		assert_eq!(playlist.segments().len(), 3);
		assert_eq!(playlist.media_sequence(), 1);
		// 暗号化の無い一覧は AllowAes128 でも鍵を持たない
		let plain = parse_allowing(&playlist_with(&[], false, None)).unwrap();
		assert!(plain.key().is_none());
	}

	#[test]
	fn aes_playlist_rejected_for_soundcloud() {
		let text = playlist_with(&[aes_line()], false, None);
		assert_eq!(
			parse_playlist(&text, &base(), &policy(), 2000, Encryption::Reject).unwrap_err(),
			HlsError::Encrypted
		);
	}

	#[test]
	fn aes_key_before_map_rejected() {
		let text = playlist_with(&[aes_line()], true, None);
		assert_eq!(parse_allowing(&text).unwrap_err(), HlsError::Encrypted);
	}

	#[test]
	fn aes_two_keys_rejected() {
		let text = playlist_with(&[aes_line(), aes_line()], false, None);
		assert_eq!(parse_allowing(&text).unwrap_err(), HlsError::Encrypted);
		// 鍵の後の METHOD=NONE (暗号化の切り替え) も断る
		let text = playlist_with(
			&[aes_line(), "#EXT-X-KEY:METHOD=NONE".to_owned()],
			false,
			None,
		);
		assert_eq!(parse_allowing(&text).unwrap_err(), HlsError::Encrypted);
		// 断片の途中から始まる鍵も断る
		let mut text = playlist_with(&[], false, None);
		text = text.replacen(
			"#EXTINF:6.000,\nhttps://asset.domand.nicovideo.jp/x/2",
			&format!(
				"{}\n#EXTINF:6.000,\nhttps://asset.domand.nicovideo.jp/x/2",
				aes_line()
			),
			1,
		);
		assert_eq!(parse_allowing(&text).unwrap_err(), HlsError::Encrypted);
	}

	#[test]
	fn aes_keyformat_other_rejected() {
		let other = format!(
			"{},KEYFORMAT=\"com.apple.streamingkeydelivery\"",
			aes_line()
		);
		assert_eq!(
			parse_allowing(&playlist_with(&[other], false, None)).unwrap_err(),
			HlsError::Encrypted
		);
		let identity = format!("{},KEYFORMAT=\"identity\"", aes_line());
		assert!(parse_allowing(&playlist_with(&[identity], false, None)).is_ok());
	}

	#[test]
	fn aes_sample_method_rejected() {
		let sample = format!("#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"{KEY_URL}\",IV=0x{IV_HEX}");
		assert_eq!(
			parse_allowing(&playlist_with(&[sample], false, None)).unwrap_err(),
			HlsError::Encrypted
		);
		// URI の無い鍵、読めない IV、全体の鍵 (SESSION-KEY) も断る
		for line in [
			format!("#EXT-X-KEY:METHOD=AES-128,IV=0x{IV_HEX}"),
			format!("#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\",IV=0x1234"),
			format!("#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\",IV={IV_HEX}"),
			format!(
				"#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\",IV=0x{}",
				"G".repeat(32)
			),
			format!("#EXT-X-SESSION-KEY:METHOD=AES-128,URI=\"{KEY_URL}\""),
		] {
			assert_eq!(
				parse_allowing(&playlist_with(std::slice::from_ref(&line), false, None))
					.unwrap_err(),
				HlsError::Encrypted,
				"{line}"
			);
		}
	}

	#[test]
	fn aes_iv_non_hex_rejected() {
		// u8::from_str_radix は "+A" を 10 と読むため、16 進の桁でない文字は先に断る
		let line = format!(
			"#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\",IV=0x+A{}",
			&IV_HEX[2..]
		);
		assert_eq!(
			parse_allowing(&playlist_with(&[line], false, None)).unwrap_err(),
			HlsError::Encrypted
		);
		assert!(parse_iv(&format!("0x{IV_HEX}")).is_some());
		assert!(parse_iv(&format!("0x+A{}", &IV_HEX[2..])).is_none());
	}

	#[test]
	fn media_sequence_unreadable_ignored_for_soundcloud() {
		// Reject (SoundCloud) は今までどおり、読めない EXT-X-MEDIA-SEQUENCE でも断らない
		let text = playlist_with(&[], false, None).replace(
			"#EXT-X-PLAYLIST-TYPE",
			"#EXT-X-MEDIA-SEQUENCE:x
#EXT-X-PLAYLIST-TYPE",
		);
		let playlist = parse_playlist(&text, &base(), &policy(), 2000, Encryption::Reject).unwrap();
		assert_eq!(playlist.media_sequence(), 0);
		assert_eq!(playlist.segments().len(), 3);
	}

	#[test]
	fn aes_key_host_not_allowed() {
		for uri in [
			"https://evil.example/audio.key",
			"http://delivery.domand.nicovideo.jp/audio.key",
		] {
			let line = format!("#EXT-X-KEY:METHOD=AES-128,URI=\"{uri}\",IV=0x{IV_HEX}");
			assert_eq!(
				parse_allowing(&playlist_with(&[line], false, None)).unwrap_err(),
				HlsError::HostNotAllowed,
				"{uri}"
			);
		}
	}

	#[test]
	fn aes_iv_missing_uses_sequence() {
		let line = format!("#EXT-X-KEY:METHOD=AES-128,URI=\"{KEY_URL}\"");
		let playlist =
			parse_allowing(&playlist_with(std::slice::from_ref(&line), false, Some(7))).unwrap();
		assert_eq!(playlist.key().unwrap().iv(), KeyIv::Sequence);
		assert_eq!(playlist.media_sequence(), 7);
		let playlist = parse_allowing(&playlist_with(&[line], false, None)).unwrap();
		assert_eq!(playlist.media_sequence(), 0);
		// 読めない EXT-X-MEDIA-SEQUENCE は形の外れ
		let broken = playlist_with(&[], false, None).replace(
			"#EXT-X-PLAYLIST-TYPE",
			"#EXT-X-MEDIA-SEQUENCE:x\n#EXT-X-PLAYLIST-TYPE",
		);
		assert!(matches!(
			parse_allowing(&broken),
			Err(HlsError::UnexpectedShape(_))
		));
	}
}

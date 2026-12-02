//! SoundCloud とニコニコ動画の HLS (fMP4) の一覧と断片の目録。
//! - `playlist` が一覧 (m3u8) の読み取りと、要求を送ってよい URL の判定 (`HostPolicy`)
//! - `crypto` が AES-128-CBC で暗号化した断片の復号と鍵の取得 (ニコニコ動画)
//! - `remux` が MP4 の箱の読み書き。初期化の断片と各断片の `moof` を読み、断片化していない `moov` を組む
//! - `index` が目録 (`HlsIndex`) の組み立て。初期化の断片と各断片の先頭を並列で取る
//! - `input` が目録から 1 つの MP4 を見せる Songbird の入力 (`HlsRequest`)。断片の中身を Range で読み、シークできる
//! - `encrypted` が `input` の中で使う、暗号化した断片を丸ごと取って解く読み方と、解いた断片の持ち分
//!
//! 一覧・鍵・断片の URL は署名を含むため、エラーの文言にもログにも URL を入れない。鍵と Cookie も出さない。

pub mod crypto;
mod encrypted;
pub mod index;
pub mod input;
pub mod playlist;
pub mod remux;

pub use crypto::{fetch_key, SegmentCipher, AES_BLOCK_BYTES, AES_KEY_BYTES};
pub use index::{build_index, expires_of, HlsIndex, IndexedSegment};
pub use input::{HlsRefreshConfig, HlsRequest, HlsStream};
pub use playlist::{
	fetch_playlist, parse_playlist, Encryption, HlsKeyRef, HlsPlaylist, HostPolicy, KeyIv,
	PlaylistSegment,
};
pub use remux::{
	parse_fragment, parse_fragment_parts, parse_init, remux_head, FragmentError, FragmentInfo,
	InitInfo, PayloadPart,
};

use std::fmt;

use reqwest::header::{HeaderValue, COOKIE};
use reqwest::{RequestBuilder, StatusCode};
use url::Url;

use crate::audio::ranged::{ChunkError, SourceError};
use crate::domain::{ResolveError, ResolveErrorCode};

/// `ChunkError::Source` に包むときの取得先の種類。文言は「HLS の取得に失敗しました: …」になる。
const HLS_SOURCE_KIND: &str = "HLS";

/// URL を `Debug` で書くとき、問い合わせ (署名) と利用者情報を伏せる包み。
///
/// - 書くのは方式・ホスト・ポート・パスだけ。問い合わせと断片識別子は `?…` とだけ書く
///
/// # 呼び出し例
/// ```ignore
/// f.debug_struct("X").field("url", &RedactedUrl(&self.url)).finish()
/// ```
pub(crate) struct RedactedUrl<'a>(pub(crate) &'a Url);

impl fmt::Debug for RedactedUrl<'_> {
	/// `https://host/path` の形で書き、問い合わせがあれば `?…` を足す。
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		let url = self.0;
		write!(
			f,
			"\"{}://{}",
			url.scheme(),
			url.host_str().unwrap_or_default()
		)?;
		if let Some(port) = url.port() {
			write!(f, ":{port}")?;
		}
		write!(f, "{}", url.path())?;
		if url.query().is_some() || url.fragment().is_some() {
			write!(f, "?…")?;
		}
		write!(f, "\"")
	}
}

/// `Cookie` の見出しの値を作る。値はログに出さない印 (`set_sensitive`) を付ける。
///
/// # 引数
/// - `cookie`: `Cookie` の見出しの値 (`domand_bid=<値>`)。None なら付けない
///
/// # 戻り値
/// 見出しの値。`cookie` が None なら None
///
/// # エラー
/// 見出しの値に使えない文字を含むとき `UnexpectedShape` (文言に値を入れない)。
///
/// # 呼び出し例
/// ```ignore
/// let cookie = cookie_header(Some("domand_bid=abc"))?;
/// ```
pub(crate) fn cookie_header(cookie: Option<&str>) -> Result<Option<HeaderValue>, HlsError> {
	cookie
		.map(|cookie| {
			let mut value = HeaderValue::from_str(cookie)
				.map_err(|_| HlsError::UnexpectedShape("invalid cookie"))?;
			value.set_sensitive(true);
			Ok(value)
		})
		.transpose()
}

/// 要求に `Cookie` の見出しを付ける。`cookie` が None なら何も付けない。
///
/// # 引数
/// - `request`: 組み立て中の要求
/// - `cookie`: `cookie_header` で作った値
///
/// # 戻り値
/// 見出しを付けた要求
///
/// # 呼び出し例
/// ```ignore
/// let response = with_cookie(client.get(url.clone()), cookie.as_ref()).send().await?;
/// ```
pub(crate) fn with_cookie(request: RequestBuilder, cookie: Option<&HeaderValue>) -> RequestBuilder {
	match cookie {
		Some(cookie) => request.header(COOKIE, cookie.clone()),
		None => request,
	}
}

/// 一覧の読み取りと目録の組み立ての失敗。
///
/// - 文言に URL を含めない (署名を含むため)
/// - `Transport` は reqwest のエラーから URL を外した文字列を持つ
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HlsError {
	/// 受け付けない暗号化がある (SoundCloud の `METHOD=NONE` 以外、ニコニコ動画の想定の形から外れた `EXT-X-KEY`)
	#[error("一覧が暗号化された断片を指しています")]
	Encrypted,
	/// `EXT-X-PLAYLIST-TYPE:VOD` も `EXT-X-ENDLIST` も無い
	#[error("一覧が VOD ではありません")]
	NotVod,
	/// `EXT-X-MAP` (初期化の断片) が無い
	#[error("一覧に EXT-X-MAP がありません")]
	MissingMap,
	/// `EXT-X-BYTERANGE` (または `EXT-X-MAP` の `BYTERANGE`) がある
	#[error("一覧が EXT-X-BYTERANGE を使っています")]
	ByteRange,
	/// 一覧そのもの、または一覧の中の URL が許可の外 (https でない、ホストが一覧に無い)
	#[error("許可されていないホストの URL です")]
	HostNotAllowed,
	/// 断片の数が上限を超えた
	#[error("断片の数が上限を超えています")]
	TooManySegments,
	/// 一覧の先頭が `#EXTM3U` でない
	#[error("一覧の先頭が #EXTM3U ではありません")]
	BadHeader,
	/// 断片や応答の形が想定から外れた。目録を作らずに予備の入力へ回すための区分
	#[error("想定の形から外れています: {0}")]
	UnexpectedShape(&'static str),
	/// 成功以外の状態コード (転送の 3xx を含む)
	#[error("HTTP の状態コード {0}")]
	Http(StatusCode),
	/// 送受信の失敗。URL を外した reqwest のエラーの文言
	#[error("通信に失敗しました: {0}")]
	Transport(String),
	/// 上限時間を過ぎた
	#[error("上限時間を過ぎました")]
	Timeout,
}

impl HlsError {
	/// 解決のエラーに直す。`UnexpectedShape` だけは直さず None を返す。
	///
	/// - `UnexpectedShape` は曲の失敗ではなく「目録を作らずに予備の入力 (PipeInput) で流す」合図のため、
	///   呼び出し側が None を受けて目録の無い解決結果を返す
	/// - `Encrypted` は `Drm`、`TooManySegments` は `TooLong`
	/// - `HostNotAllowed`・`NotVod`・`MissingMap`・`ByteRange`・`BadHeader`・`Http(3xx)` は `UnsupportedUrl`
	/// - `Http(429)` と `Http(5xx)`・`Transport` は `Internal` (解決のやり直しに回る)。そのほかの `Http(4xx)` は `NotFound`
	/// - `Timeout` は `ResolveError::Timeout` (今の解決の時間切れと同じ扱い)
	///
	/// # 戻り値
	/// 対応する `ResolveError`。`UnexpectedShape` なら None
	///
	/// # 呼び出し例
	/// ```ignore
	/// match error.to_resolve_error() {
	///     Some(resolve) => return Err(resolve),
	///     None => return Ok(stream_without_index),
	/// }
	/// ```
	pub fn to_resolve_error(&self) -> Option<ResolveError> {
		let code = match self {
			Self::UnexpectedShape(_) => return None,
			Self::Timeout => return Some(ResolveError::Timeout),
			Self::Encrypted => ResolveErrorCode::Drm,
			Self::TooManySegments => ResolveErrorCode::TooLong,
			Self::HostNotAllowed
			| Self::NotVod
			| Self::MissingMap
			| Self::ByteRange
			| Self::BadHeader => ResolveErrorCode::UnsupportedUrl,
			Self::Http(status) if status.is_redirection() => ResolveErrorCode::UnsupportedUrl,
			Self::Http(status) if *status == StatusCode::TOO_MANY_REQUESTS => {
				ResolveErrorCode::Internal
			}
			Self::Http(status) if status.is_client_error() => ResolveErrorCode::NotFound,
			Self::Http(_) | Self::Transport(_) => ResolveErrorCode::Internal,
		};
		Some(ResolveError::Worker {
			code,
			message: self.to_string(),
		})
	}

	/// reqwest のエラーを URL を外して `Transport` に直す。文言は原因 (接続の失敗の理由など) までつなぐ。
	///
	/// # 引数
	/// - `error`: reqwest のエラー
	///
	/// # 戻り値
	/// `HlsError::Transport` (文言に URL を含まない)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let response = request.send().await.map_err(HlsError::transport)?;
	/// ```
	pub(crate) fn transport(error: reqwest::Error) -> Self {
		Self::Transport(crate::net::error_text::error_text(error))
	}
}

impl From<HlsError> for ChunkError {
	/// HLS の失敗を、入力の読み取りのエラー (`ChunkError::Source`) に包む。
	///
	/// - 文言は「HLS の取得に失敗しました: <HlsError の文言>」。`HlsError` は `source` でたどれる
	///
	/// # 呼び出し例
	/// ```ignore
	/// let playlist = fetch_playlist(...).await.map_err(ChunkError::from)?;
	/// ```
	fn from(error: HlsError) -> Self {
		ChunkError::Source(SourceError::new(HLS_SOURCE_KIND, error))
	}
}

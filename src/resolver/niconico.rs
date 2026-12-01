//! ニコニコ動画の曲の解決。
//!
//! - 解決はワーカー (`CachedResolver`) に任せ、`protocol` が `m3u8_native` (HLS) なら、同じ解決の中で
//!   一覧と鍵を取って暗号化した断片の目録 (`HlsIndex`) を作り、`ResolvedStream::hls` に付ける。
//!   全長 (`filesize`) は目録の全長にする
//! - 配信への要求 (一覧・鍵・初期化の断片・断片) には、ワーカーが返した `hls_cookie` をいつも付ける。
//!   Cookie が無い解決結果は、配信が 403 を返すため `Internal` の失敗にする
//! - 鍵は 1 回の解決につき 1 回だけ取る (鍵の URL は 1 回しか使えない配信がある)。
//!   順序は 一覧 → 鍵 (一覧に鍵の印があるときだけ) → 目録
//! - 目録の失敗は `HlsError::to_resolve_error` で解決の失敗に直す。想定の形から外れた (`UnexpectedShape`) ときと、
//!   初期化の断片が無い (`MissingMap`) ときは失敗にせず、目録の無い解決結果を返す
//! - 取り直しは毎回ワーカーで解決し直す。再生中の取り直し (`refresh_url_only`) と PipeInput の前の取り直し
//!   (`refresh_without_index`) は目録を作らず、新しい一覧の URL と `hls_cookie` だけを返す
//! - 目録を作る時間は、ワーカーの解決の上限とは別に `niconico.index_timeout_secs` で打ち切る (一覧と鍵の取得を含む)
//! - `niconico.enabled = false` なら、ワーカーにもネットワークにも触れずに `NiconicoDisabled` を返す
//! - 一覧・鍵・断片の URL、鍵、Cookie はログにもエラーの文言にも出さない
//! - 渡す HTTP の client は転送をたどらない設定 (`redirect::Policy::none()`) にする
//!
//! 呼び出し方:
//! ```ignore
//! let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build()?;
//! let niconico = Arc::new(NiconicoResolver::new(cached, client, config.niconico.clone()));
//! let stream = niconico.resolve(&key, Priority::Interactive).await?;
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use url::Url;

use crate::audio::hls::{
	build_index, fetch_key, fetch_playlist, Encryption, HlsError, HlsIndex, HostPolicy,
	SegmentCipher,
};
use crate::config::{HlsSourceConfig, NiconicoConfig};
use crate::domain::{Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey};
use crate::resolver::cached::CachedResolver;
use crate::resolver::soundcloud::index_failure_to_resolve_error;
use crate::resolver::Resolver;

/// 断片の目録を作る対象のプロトコル (yt-dlp の HLS の取得の名前)。
const HLS_PROTOCOL: &str = "m3u8_native";
/// ニコニコ動画の再生が無効なときのエラーの文言 (ログに出る。利用者には文面の表で見せる)。
const DISABLED_MESSAGE: &str = "ニコニコ動画の再生は無効です";
/// 一覧の URL を読めないときのエラーの文言。
const BAD_PLAYLIST_URL_MESSAGE: &str = "一覧の URL を読めません";
/// 解決結果に配信の Cookie が無いときのエラーの文言。
const MISSING_COOKIE_MESSAGE: &str = "解決結果に配信の Cookie がありません";

/// コード付きのエラーを作る。
///
/// # 引数
/// - `code`: エラーコード
/// - `message`: ログに出る説明 (URL や Cookie を含めない)
///
/// # 戻り値
/// `ResolveError::Worker`
///
/// # 例
/// `return Err(coded(ResolveErrorCode::Internal, MISSING_COOKIE_MESSAGE));`
fn coded(code: ResolveErrorCode, message: &str) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.to_owned(),
	}
}

/// ニコニコ動画の曲の解決器。ワーカーの解決に暗号化した断片の目録を付ける。
///
/// 呼び出し方:
/// ```ignore
/// let niconico = NiconicoResolver::new(cached, client, config.niconico.clone());
/// let stream = niconico.resolve(&key, Priority::Prefetch).await?;
/// let fresh = niconico.refresh_url_only(&key, &stream.format_id).await?;
/// ```
pub struct NiconicoResolver {
	cached: Arc<CachedResolver>,
	client: reqwest::Client,
	config: NiconicoConfig,
	/// 一覧・鍵・断片の URL の判定 (`HlsRefreshConfig::policy` と同じ作り)
	policy: HostPolicy,
}

impl NiconicoResolver {
	/// 本番の解決器を作る。
	///
	/// - 一覧・鍵・断片の判定は `HostPolicy::from_source` (https だけ。再生の取り直しと同じ)
	///
	/// # 引数
	/// - `cached`: ワーカーとキャッシュの解決器
	/// - `client`: 転送をたどらない HTTP の client (一覧・鍵・断片で共有する)
	/// - `config`: `[niconico]` の設定
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `let niconico = NiconicoResolver::new(cached, client, config.niconico.clone());`
	pub fn new(
		cached: Arc<CachedResolver>,
		client: reqwest::Client,
		config: NiconicoConfig,
	) -> Self {
		let policy = HostPolicy::from_source(&HlsSourceConfig::from(&config));
		Self::with_policy(cached, client, config, policy)
	}

	/// 判定を指定して作る。試験の配信 (127.0.0.1 の http) へ向けるときに使う。
	///
	/// # 引数
	/// - `cached`: ワーカーとキャッシュの解決器
	/// - `client`: 転送をたどらない HTTP の client
	/// - `config`: `[niconico]` の設定
	/// - `policy`: 一覧・鍵・断片の URL の判定
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `let niconico = NiconicoResolver::with_policy(cached, client, config, server.policy());`
	pub fn with_policy(
		cached: Arc<CachedResolver>,
		client: reqwest::Client,
		config: NiconicoConfig,
		policy: HostPolicy,
	) -> Self {
		Self {
			cached,
			client,
			config,
			policy,
		}
	}

	/// ニコニコ動画の再生を受け付けるかを確かめる。
	///
	/// # 戻り値
	/// 受け付けるなら `Ok(())`
	///
	/// # エラー
	/// `niconico.enabled = false` なら `NiconicoDisabled`
	///
	/// # 例
	/// `niconico.ensure_enabled()?;`
	pub fn ensure_enabled(&self) -> Result<(), ResolveError> {
		if self.config.enabled {
			Ok(())
		} else {
			Err(coded(ResolveErrorCode::NiconicoDisabled, DISABLED_MESSAGE))
		}
	}

	/// ワーカーで解決し、HLS なら暗号化した断片の目録を付ける。
	///
	/// # 引数
	/// - `key`: ニコニコ動画の曲の識別子
	/// - `priority`: ワーカーの待ち行列の段
	///
	/// # 戻り値
	/// 解決結果。HLS で目録を作れたら `hls` が Some で、`filesize` は目録の全長
	///
	/// # エラー
	/// 無効なら `NiconicoDisabled`。ワーカーの失敗。Cookie が無ければ `Internal`。
	/// 目録の失敗 (`index_failure_to_resolve_error` の対応)
	///
	/// # 例
	/// `let stream = niconico.resolve(&key, Priority::Interactive).await?;`
	pub async fn resolve(
		&self,
		key: &TrackKey,
		priority: Priority,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		let stream = self.cached.resolve(key, priority).await?;
		self.attach_index(stream).await
	}

	/// ワーカーで解決し直し、HLS なら暗号化した断片の目録を付ける。アクターが入力を作り直すときに使う。
	///
	/// # 引数
	/// - `key`: ニコニコ動画の曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果 (目録付き)
	///
	/// # エラー
	/// `resolve` と同じ
	///
	/// # 例
	/// `let fresh = niconico.refresh(&key, Some("audio-aac-64kbps")).await?;`
	pub async fn refresh(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		let stream = Resolver::refresh(self.cached.as_ref(), key, format_id).await?;
		self.attach_index(stream).await
	}

	/// ワーカーで解決し直し、目録を作らずに返す。再生中の入力が一覧と鍵を取り直すときに使う。
	///
	/// - 入力は返った `url` (新しい一覧の URL) と `hls_cookie` から、一覧と鍵を取り直す
	///
	/// # 引数
	/// - `key`: ニコニコ動画の曲の識別子
	/// - `format_id`: 最初の解決で得た形式
	///
	/// # 戻り値
	/// 新しい解決結果 (`hls` は None。`hls_cookie` は新しい値)
	///
	/// # エラー
	/// 無効なら `NiconicoDisabled`。ワーカーの失敗
	///
	/// # 例
	/// `let fresh = niconico.refresh_url_only(&key, "audio-aac-64kbps").await?;`
	pub async fn refresh_url_only(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		self.refresh_without_index(key, Some(format_id)).await
	}

	/// ワーカーで解決し直し、目録を作らずに返す。PipeInput で流し直す前の取り直しに使う。
	///
	/// - 一覧・鍵・断片の取得も `index_timeout_secs` の待ちもしない
	///
	/// # 引数
	/// - `key`: ニコニコ動画の曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果 (`hls` は None)
	///
	/// # エラー
	/// 無効なら `NiconicoDisabled`。ワーカーの失敗
	///
	/// # 例
	/// `let fresh = niconico.refresh_without_index(&key, Some("audio-aac-64kbps")).await?;`
	pub async fn refresh_without_index(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		Resolver::refresh(self.cached.as_ref(), key, format_id).await
	}

	/// HLS の解決結果に暗号化した断片の目録を付ける。HLS でなければそのまま返す。
	///
	/// - 作った時間・断片の数・全長を DEBUG に出す (URL・鍵・Cookie は出さない)
	/// - 想定の形から外れたときと `EXT-X-MAP` が無いときは WARN を出し、目録の無い解決結果を返す
	///
	/// # 引数
	/// - `stream`: ワーカーの解決結果
	///
	/// # 戻り値
	/// 目録を付けた (または付けない) 解決結果
	///
	/// # エラー
	/// 一覧の URL が読めないか Cookie が無ければ `Internal`。目録の失敗は `index_failure_to_resolve_error` の対応
	///
	/// # 例
	/// `let stream = self.attach_index(stream).await?;`
	async fn attach_index(
		&self,
		mut stream: ResolvedStream,
	) -> Result<ResolvedStream, ResolveError> {
		if stream.protocol != HLS_PROTOCOL {
			return Ok(stream);
		}
		let url = Url::parse(&stream.url)
			.map_err(|_| coded(ResolveErrorCode::Internal, BAD_PLAYLIST_URL_MESSAGE))?;
		let cookie = stream
			.hls_cookie
			.as_ref()
			.map(|cookie| cookie.as_str().to_owned())
			.ok_or_else(|| coded(ResolveErrorCode::Internal, MISSING_COOKIE_MESSAGE))?;
		let started = Instant::now();
		match self.build(&url, &cookie).await {
			Ok(index) => {
				tracing::debug!(
					format_id = %stream.format_id,
					elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
					segments = index.segments().len(),
					total_len = index.total_len(),
					"断片の目録を作りました"
				);
				stream.filesize = index.total_len();
				stream.hls = Some(Arc::new(index));
				Ok(stream)
			}
			Err(error) => match index_failure_to_resolve_error(&error) {
				Some(resolve) => Err(resolve),
				None => {
					// HlsError の文言は URL を含まない
					tracing::warn!(
						format_id = %stream.format_id,
						%error,
						"断片の目録を作れないため、目録なしで流します (シークはできません)"
					);
					Ok(stream)
				}
			},
		}
	}

	/// 一覧を取り、鍵を 1 回だけ取って、暗号化した断片の目録を作る。全体を `index_timeout_secs` で打ち切る。
	///
	/// # 引数
	/// - `url`: 一覧の URL
	/// - `cookie`: 配信への要求に付ける Cookie (`domand_bid=<値>`)
	///
	/// # 戻り値
	/// 断片の目録
	///
	/// # エラー
	/// `fetch_playlist`・`fetch_key`・`build_index` のエラー。全体の上限を過ぎたら `Timeout`
	///
	/// # 例
	/// `let index = self.build(&url, "domand_bid=abc").await?;`
	async fn build(&self, url: &Url, cookie: &str) -> Result<HlsIndex, HlsError> {
		let limit = Duration::from_secs(self.config.index_timeout_secs);
		let work = async {
			let playlist = fetch_playlist(
				&self.client,
				url,
				&self.policy,
				self.config.max_segments,
				limit,
				Some(cookie),
				Encryption::AllowAes128,
			)
			.await?;
			// 鍵の URL は 1 回しか使えない配信があるため、ここで 1 回だけ取る
			let cipher = match playlist.key() {
				Some(key_ref) => {
					let key = fetch_key(
						&self.client,
						key_ref.uri(),
						&self.policy,
						Some(cookie),
						limit,
					)
					.await?;
					Some(SegmentCipher::new(
						key,
						key_ref.iv(),
						playlist.media_sequence(),
					))
				}
				None => None,
			};
			build_index(
				&self.client,
				playlist,
				&HlsSourceConfig::from(&self.config),
				cipher,
				Some(cookie),
			)
			.await
		};
		tokio::time::timeout(limit, work)
			.await
			.map_err(|_| HlsError::Timeout)?
	}
}

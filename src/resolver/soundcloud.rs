//! SoundCloud の曲の解決と短縮リンクの展開。
//!
//! - 解決はワーカー (`CachedResolver`) に任せ、`protocol` が `m3u8_native` (HLS) なら、同じ解決の中で
//!   一覧を取って断片の目録 (`HlsIndex`) を作り、`ResolvedStream::hls` に付ける。全長 (`filesize`) は目録の全長にする
//! - 進んだ取得の MP3 (`https`) や他のプロトコルは目録を作らずにそのまま返す
//! - 目録の失敗は `HlsError::to_resolve_error` で解決の失敗に直す。想定の形から外れた (`UnexpectedShape`) ときと、
//!   初期化の断片が無い (`MissingMap`。Opus の HLS など) ときは失敗にせず、目録の無い解決結果を返す
//!   (PipeInput で流れる。シークはできない)
//! - PipeInput で流し直す前の取り直し (`refresh_without_index`) は目録を作らない
//! - 目録を作る時間は、ワーカーの解決の上限とは別に `soundcloud.index_timeout_secs` で打ち切る (一覧の取得を含む)
//! - `soundcloud.enabled = false` なら、ワーカーにもネットワークにも触れずに `SoundCloudDisabled` を返す
//! - 短縮リンク (`on.soundcloud.com`) は 1 回だけ要求を送り、転送の先 (`Location`) を `query::classify` にかける。
//!   転送はたどらない。行き先が SoundCloud の曲かプレイリストでなければ断る
//! - 一覧・断片・短縮リンクの URL は署名や追跡の問い合わせを含むため、ログにもエラーの文言にも出さない
//! - 渡す HTTP の client は転送をたどらない設定 (`redirect::Policy::none()`) にする
//!
//! 呼び出し方:
//! ```ignore
//! let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build()?;
//! let soundcloud = Arc::new(SoundCloudResolver::new(cached, client, config.soundcloud.clone()));
//! let stream = soundcloud.resolve(&key, Priority::Interactive).await?;
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::LOCATION;
use reqwest::StatusCode;
use url::Url;

use crate::audio::hls::{build_index, fetch_playlist, Encryption, HlsError, HlsIndex, HostPolicy};
use crate::config::{HlsSourceConfig, SoundCloudConfig};
use crate::domain::{
	Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey, TrackKind, SOUNDCLOUD_HOST,
	SOUNDCLOUD_SHORT_HOST,
};
use crate::guild::query::{classify, Query};
use crate::resolver::cached::CachedResolver;
use crate::resolver::Resolver;

/// 断片の目録を作る対象のプロトコル (yt-dlp の HLS の取得の名前)。
const HLS_PROTOCOL: &str = "m3u8_native";
/// 本番の短縮リンクの要求に https を求めるか。
const SHORT_LINK_REQUIRE_HTTPS: bool = true;
/// SoundCloud の再生が無効なときのエラーの文言 (ログに出る。利用者には文面の表で見せる)。
const DISABLED_MESSAGE: &str = "SoundCloud の再生は無効です";
/// 一覧の URL を読めないときのエラーの文言。
const BAD_PLAYLIST_URL_MESSAGE: &str = "一覧の URL を読めません";
/// 短縮リンクの要求先を判定が許さないときのエラーの文言。
const SHORT_LINK_NOT_ALLOWED_MESSAGE: &str = "短縮リンクの要求先が許可されていません";
/// 短縮リンクの要求の送受信に失敗したときのエラーの文言の頭。後ろに失敗の理由 (URL を除く) を付ける。
const SHORT_LINK_REQUEST_FAILED_MESSAGE: &str = "短縮リンクの要求に失敗しました";
/// 短縮リンクの転送の応答に `Location` が無いときのエラーの文言。
const SHORT_LINK_NO_LOCATION_MESSAGE: &str = "短縮リンクの応答に Location がありません";
/// 短縮リンクの `Location` を URL として読めないときのエラーの文言。
const SHORT_LINK_BAD_LOCATION_MESSAGE: &str = "短縮リンクの Location を読めません";
/// 短縮リンクの行き先が SoundCloud の曲でもプレイリストでもないときのエラーの文言。
const SHORT_LINK_BAD_TARGET_MESSAGE: &str =
	"短縮リンクの行き先が SoundCloud の曲でもプレイリストでもありません";
/// 短縮リンクの応答が転送でないときのエラーの文言の頭。後ろに状態コードを付ける。
const SHORT_LINK_NOT_REDIRECT_MESSAGE: &str = "短縮リンクの応答が転送ではありません";

/// 設定で SoundCloud を断るときのエラーを作る。
///
/// # 戻り値
/// `SoundCloudDisabled` のエラー
///
/// # 例
/// `return Err(disabled());`
fn disabled() -> ResolveError {
	ResolveError::Worker {
		code: ResolveErrorCode::SoundCloudDisabled,
		message: DISABLED_MESSAGE.to_owned(),
	}
}

/// コード付きのエラーを作る。
///
/// # 引数
/// - `code`: エラーコード
/// - `message`: ログに出る説明 (URL を含めない)
///
/// # 戻り値
/// `ResolveError::Worker`
///
/// # 例
/// `return Err(coded(ResolveErrorCode::UnsupportedUrl, SHORT_LINK_BAD_TARGET_MESSAGE));`
fn coded(code: ResolveErrorCode, message: &str) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.to_owned(),
	}
}

/// 目録の作成の失敗を、SoundCloud の解決の失敗に直す。目録なしで流すものは None を返す。
///
/// - `UnexpectedShape` (`HlsError::to_resolve_error` が None) と `MissingMap` は目録なし (PipeInput で流す)。
///   `MissingMap` は初期化の断片を持たない一覧 (Opus の HLS など) で、PipeInput なら再生できる
/// - それ以外は `HlsError::to_resolve_error` の対応
///
/// # 引数
/// - `error`: 一覧の取得か目録の組み立ての失敗
///
/// # 戻り値
/// 解決の失敗。目録なしで流すなら None
///
/// # 例
/// `assert!(index_failure_to_resolve_error(&HlsError::MissingMap).is_none());`
pub(crate) fn index_failure_to_resolve_error(error: &HlsError) -> Option<ResolveError> {
	match error {
		HlsError::MissingMap => None,
		other => other.to_resolve_error(),
	}
}

/// 文字列が SoundCloud のページのホスト (`soundcloud.com`) の URL か。
///
/// - `query::classify` が返す SoundCloud のプレイリストの URL は、このホストに正規化してある
///
/// # 引数
/// - `url`: URL の文字列
///
/// # 戻り値
/// 解釈でき、ホストが `soundcloud.com` なら true
///
/// # 例
/// `assert!(is_soundcloud_page_url("https://soundcloud.com/a/sets/b"));`
pub fn is_soundcloud_page_url(url: &str) -> bool {
	Url::parse(url)
		.ok()
		.is_some_and(|url| url.host_str() == Some(SOUNDCLOUD_HOST))
}

/// 短縮リンクの行き先を問い合わせる役。
///
/// - 1 回の要求の応答の `Location` だけを読む。転送の先へ 2 回目の要求を送らない
/// - 要求を送ってよいのは判定 (`HostPolicy`) が許す URL だけ。本番は `on.soundcloud.com` の https に固定する
///
/// 呼び出し方:
/// ```ignore
/// let expander = ShortLinkExpander::new(client, Duration::from_secs(5));
/// let query = expander.expand(&url).await?;
/// ```
pub struct ShortLinkExpander {
	client: reqwest::Client,
	timeout: Duration,
	policy: HostPolicy,
}

impl ShortLinkExpander {
	/// 本番の展開役を作る。要求先は `on.soundcloud.com` の https だけ。
	///
	/// # 引数
	/// - `client`: 転送をたどらない HTTP の client
	/// - `timeout`: 要求の上限時間 (`soundcloud.short_link_timeout_secs`)
	///
	/// # 戻り値
	/// 展開役
	///
	/// # 例
	/// `let expander = ShortLinkExpander::new(client, Duration::from_secs(5));`
	pub fn new(client: reqwest::Client, timeout: Duration) -> Self {
		let policy = HostPolicy::new(
			vec![SOUNDCLOUD_SHORT_HOST.to_owned()],
			SHORT_LINK_REQUIRE_HTTPS,
		);
		Self::with_policy(client, timeout, policy)
	}

	/// 要求先の判定を指定して作る。試験の配信 (127.0.0.1 の http) へ向けるときに使う。
	///
	/// # 引数
	/// - `client`: 転送をたどらない HTTP の client
	/// - `timeout`: 要求の上限時間
	/// - `policy`: 要求を送ってよい短縮リンクの URL の判定
	///
	/// # 戻り値
	/// 展開役
	///
	/// # 例
	/// `let expander = ShortLinkExpander::with_policy(client, timeout, HostPolicy::new(vec!["127.0.0.1".into()], false));`
	pub fn with_policy(client: reqwest::Client, timeout: Duration, policy: HostPolicy) -> Self {
		Self {
			client,
			timeout,
			policy,
		}
	}

	/// 短縮リンクの行き先を得る。
	///
	/// - 要求は 1 回 (GET)。本文は読まない
	/// - 転送 (3xx) の `Location` を、要求の URL を基準に解釈してから `classify` にかける
	///
	/// # 引数
	/// - `url`: 短縮リンクの URL
	///
	/// # 戻り値
	/// SoundCloud の曲なら `Query::Track`、SoundCloud のプレイリストなら `Query::Playlist`
	///
	/// # エラー
	/// - `Timeout`: 上限時間を過ぎた
	/// - `NotFound`: 404・410 (短縮リンクが無い)
	/// - `Internal`: 送受信の失敗、429、5xx (一時的な失敗)
	/// - `UnsupportedUrl`: 判定が許さない URL、それ以外の状態コード、`Location` が無いか読めない、
	///   行き先が SoundCloud の曲でもプレイリストでもない (他のサイト、投稿者のページ、別の短縮リンク)
	///
	/// # 例
	/// `let query = expander.expand(&url).await?;`
	pub async fn expand(&self, url: &Url) -> Result<Query, ResolveError> {
		if !self.policy.allows(url) {
			return Err(coded(
				ResolveErrorCode::UnsupportedUrl,
				SHORT_LINK_NOT_ALLOWED_MESSAGE,
			));
		}
		let response = tokio::time::timeout(self.timeout, self.client.get(url.clone()).send())
			.await
			.map_err(|_| ResolveError::Timeout)?
			.map_err(|e| {
				ResolveError::Worker {
					code: ResolveErrorCode::Internal,
					// URL には追跡の問い合わせが入りうるため、エラーの文言から除く
					message: format!("{SHORT_LINK_REQUEST_FAILED_MESSAGE}: {}", e.without_url()),
				}
			})?;
		let status = response.status();
		if !status.is_redirection() {
			return Err(status_error(status));
		}
		let location = response
			.headers()
			.get(LOCATION)
			.and_then(|value| value.to_str().ok())
			.ok_or_else(|| {
				coded(
					ResolveErrorCode::UnsupportedUrl,
					SHORT_LINK_NO_LOCATION_MESSAGE,
				)
			})?;
		let target = url.join(location).map_err(|_| {
			coded(
				ResolveErrorCode::UnsupportedUrl,
				SHORT_LINK_BAD_LOCATION_MESSAGE,
			)
		})?;
		match classify(target.as_str()) {
			Query::Track(key) if key.kind() == TrackKind::SoundCloud => {
				tracing::debug!("短縮リンクを曲に直しました");
				Ok(Query::Track(key))
			}
			Query::Playlist(list) if is_soundcloud_page_url(&list) => {
				tracing::debug!("短縮リンクをプレイリストに直しました");
				Ok(Query::Playlist(list))
			}
			_ => Err(coded(
				ResolveErrorCode::UnsupportedUrl,
				SHORT_LINK_BAD_TARGET_MESSAGE,
			)),
		}
	}
}

/// 転送でない応答の状態コードをエラーにする。
///
/// # 引数
/// - `status`: 短縮リンクの応答の状態コード
///
/// # 戻り値
/// 404・410 は `NotFound`、429・5xx は `Internal`、それ以外は `UnsupportedUrl`
///
/// # 例
/// `return Err(status_error(StatusCode::NOT_FOUND));`
fn status_error(status: StatusCode) -> ResolveError {
	let code = if status == StatusCode::NOT_FOUND || status == StatusCode::GONE {
		ResolveErrorCode::NotFound
	} else if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
		ResolveErrorCode::Internal
	} else {
		ResolveErrorCode::UnsupportedUrl
	};
	ResolveError::Worker {
		code,
		message: format!("{SHORT_LINK_NOT_REDIRECT_MESSAGE}: HTTP {status}"),
	}
}

/// SoundCloud の曲の解決器。ワーカーの解決に断片の目録を付ける。
///
/// 呼び出し方:
/// ```ignore
/// let soundcloud = SoundCloudResolver::new(cached, client, config.soundcloud.clone());
/// let stream = soundcloud.resolve(&key, Priority::Prefetch).await?;
/// let fresh = soundcloud.refresh_url_only(&key, &stream.format_id).await?;
/// ```
pub struct SoundCloudResolver {
	cached: Arc<CachedResolver>,
	client: reqwest::Client,
	config: SoundCloudConfig,
	/// 一覧と断片の URL の判定 (`HlsRefreshConfig::policy` と同じ作り)
	policy: HostPolicy,
	short_link: ShortLinkExpander,
}

impl SoundCloudResolver {
	/// 本番の解決器を作る。
	///
	/// - 一覧と断片の判定は `HostPolicy::from_source` (https だけ。再生の取り直しと同じ)
	/// - 短縮リンクは `on.soundcloud.com` の https だけに、`short_link_timeout_secs` の上限で送る
	///
	/// # 引数
	/// - `cached`: ワーカーとキャッシュの解決器
	/// - `client`: 転送をたどらない HTTP の client (一覧・断片・短縮リンクで共有する)
	/// - `config`: `[soundcloud]` の設定
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `let soundcloud = SoundCloudResolver::new(cached, client, config.soundcloud.clone());`
	pub fn new(
		cached: Arc<CachedResolver>,
		client: reqwest::Client,
		config: SoundCloudConfig,
	) -> Self {
		let policy = HostPolicy::from_source(&HlsSourceConfig::from(&config));
		let short_link = ShortLinkExpander::new(
			client.clone(),
			Duration::from_secs(config.short_link_timeout_secs),
		);
		Self::with_parts(cached, client, config, policy, short_link)
	}

	/// 判定と短縮リンクの展開役を指定して作る。試験の配信 (127.0.0.1 の http) へ向けるときに使う。
	///
	/// # 引数
	/// - `cached`: ワーカーとキャッシュの解決器
	/// - `client`: 転送をたどらない HTTP の client
	/// - `config`: `[soundcloud]` の設定
	/// - `policy`: 一覧と断片の URL の判定
	/// - `short_link`: 短縮リンクの展開役
	///
	/// # 戻り値
	/// 解決器
	///
	/// # 例
	/// `let soundcloud = SoundCloudResolver::with_parts(cached, client, config, server.policy(), expander);`
	pub fn with_parts(
		cached: Arc<CachedResolver>,
		client: reqwest::Client,
		config: SoundCloudConfig,
		policy: HostPolicy,
		short_link: ShortLinkExpander,
	) -> Self {
		Self {
			cached,
			client,
			config,
			policy,
			short_link,
		}
	}

	/// SoundCloud の再生を受け付けるかを確かめる。
	///
	/// # 戻り値
	/// 受け付けるなら `Ok(())`
	///
	/// # エラー
	/// `soundcloud.enabled = false` なら `SoundCloudDisabled`
	///
	/// # 例
	/// `soundcloud.ensure_enabled()?;`
	pub fn ensure_enabled(&self) -> Result<(), ResolveError> {
		if self.config.enabled {
			Ok(())
		} else {
			Err(disabled())
		}
	}

	/// ワーカーで解決し、HLS なら断片の目録を付ける。
	///
	/// # 引数
	/// - `key`: SoundCloud の曲の識別子
	/// - `priority`: ワーカーの待ち行列の段
	///
	/// # 戻り値
	/// 解決結果。HLS で目録を作れたら `hls` が Some で、`filesize` は目録の全長
	///
	/// # エラー
	/// 無効なら `SoundCloudDisabled`。ワーカーの失敗。目録の失敗 (`index_failure_to_resolve_error` の対応)
	///
	/// # 例
	/// `let stream = soundcloud.resolve(&key, Priority::Interactive).await?;`
	pub async fn resolve(
		&self,
		key: &TrackKey,
		priority: Priority,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		let stream = self.cached.resolve(key, priority).await?;
		self.attach_index(stream).await
	}

	/// ワーカーで解決し直し、HLS なら断片の目録を付ける。アクターが入力を作り直すときに使う。
	///
	/// # 引数
	/// - `key`: SoundCloud の曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果 (目録付き)
	///
	/// # エラー
	/// `resolve` と同じ
	///
	/// # 例
	/// `let fresh = soundcloud.refresh(&key, Some("hls_aac_160k")).await?;`
	pub async fn refresh(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		let stream = Resolver::refresh(self.cached.as_ref(), key, format_id).await?;
		self.attach_index(stream).await
	}

	/// ワーカーで解決し直し、目録を作らずに返す。再生中の入力が一覧の URL を取り直すときに使う。
	///
	/// - 入力は返った `url` (新しい一覧の URL) から一覧だけを取り直す。見出しは取り直さない
	///
	/// # 引数
	/// - `key`: SoundCloud の曲の識別子
	/// - `format_id`: 最初の解決で得た形式
	///
	/// # 戻り値
	/// 新しい解決結果 (`hls` は None)
	///
	/// # エラー
	/// 無効なら `SoundCloudDisabled`。ワーカーの失敗
	///
	/// # 例
	/// `let fresh = soundcloud.refresh_url_only(&key, "hls_aac_160k").await?;`
	pub async fn refresh_url_only(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		self.refresh_without_index(key, Some(format_id)).await
	}

	/// ワーカーで解決し直し、目録を作らずに返す。PipeInput で流し直す前の取り直しに使う。
	///
	/// - 断片の取得も `index_timeout_secs` の待ちもしない (PipeInput は目録を使わない)
	///
	/// # 引数
	/// - `key`: SoundCloud の曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果 (`hls` は None)
	///
	/// # エラー
	/// 無効なら `SoundCloudDisabled`。ワーカーの失敗
	///
	/// # 例
	/// `let fresh = soundcloud.refresh_without_index(&key, Some("hls_aac_160k")).await?;`
	pub async fn refresh_without_index(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.ensure_enabled()?;
		Resolver::refresh(self.cached.as_ref(), key, format_id).await
	}

	/// 短縮リンクの行き先を得る。
	///
	/// # 引数
	/// - `url`: 短縮リンクの URL
	///
	/// # 戻り値
	/// SoundCloud の曲かプレイリストの分類
	///
	/// # エラー
	/// 無効なら `SoundCloudDisabled` (要求を送らない)。そのほか `ShortLinkExpander::expand` と同じ
	///
	/// # 例
	/// `let query = soundcloud.expand_short_link(&url).await?;`
	pub async fn expand_short_link(&self, url: &Url) -> Result<Query, ResolveError> {
		self.ensure_enabled()?;
		self.short_link.expand(url).await
	}

	/// HLS の解決結果に断片の目録を付ける。HLS でなければそのまま返す。
	///
	/// - 作った時間・断片の数・全長を DEBUG に出す (URL は出さない)
	/// - 想定の形から外れたときと `EXT-X-MAP` が無いときは WARN を出し、目録の無い解決結果を返す
	///
	/// # 引数
	/// - `stream`: ワーカーの解決結果
	///
	/// # 戻り値
	/// 目録を付けた (または付けない) 解決結果
	///
	/// # エラー
	/// 一覧の URL が読めなければ `Internal`。目録の失敗は `index_failure_to_resolve_error` の対応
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
		let started = Instant::now();
		match self.build(&url).await {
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

	/// 一覧を取り、断片の目録を作る。全体を `index_timeout_secs` で打ち切る。
	///
	/// # 引数
	/// - `url`: 一覧の URL
	///
	/// # 戻り値
	/// 断片の目録
	///
	/// # エラー
	/// `fetch_playlist` と `build_index` のエラー。全体の上限を過ぎたら `Timeout`
	///
	/// # 例
	/// `let index = self.build(&url).await?;`
	async fn build(&self, url: &Url) -> Result<HlsIndex, HlsError> {
		let limit = Duration::from_secs(self.config.index_timeout_secs);
		let work = async {
			let playlist = fetch_playlist(
				&self.client,
				url,
				&self.policy,
				self.config.max_segments,
				limit,
				None,
				Encryption::Reject,
			)
			.await?;
			build_index(
				&self.client,
				playlist,
				&HlsSourceConfig::from(&self.config),
				None,
				None,
			)
			.await
		};
		tokio::time::timeout(limit, work)
			.await
			.map_err(|_| HlsError::Timeout)?
	}
}

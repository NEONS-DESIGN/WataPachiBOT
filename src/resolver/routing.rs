//! 音源の種類ごとに解決を振り分ける `Resolver`。
//!
//! - `resolve` と `refresh` は `TrackKey::kind()` で振り分ける。YouTube と Bandcamp は `CachedResolver`
//!   (ワーカー)、添付と直リンクは `DirectResolver` (ワーカーを使わない) へ渡す
//! - 添付の `resolve` はキャッシュを使い、`refresh` はキャッシュを使わずに取り直す
//! - 直リンクは `resolve` も `refresh` も毎回確かめ直す (形式の指定は使わない)
//! - SoundCloud は `SoundCloudResolver` へ渡す。`resolve` と `Resolver::refresh` は断片の目録を付け、
//!   再生中の取り直し (`UrlRefresher::refresh`) は目録を作らずに一覧の URL だけを取り直す
//! - ニコニコ動画は `NiconicoResolver` へ渡す (SoundCloud と同じ。暗号化した断片の目録を付け、再生中の取り直しは目録を作らない)
//! - `search` と `flat_playlist` は `CachedResolver` へ渡す。SoundCloud のプレイリストとニコニコ動画のマイリストは、
//!   それぞれの再生が無効ならワーカーに渡さずに断る
//! - 短縮リンクの展開 (`expand_short_link`) は `SoundCloudResolver` へ渡す
//! - 待機中のワーカーの温め (`warm_idle`) は `CachedResolver` へ渡す
//!
//! 呼び出し方:
//! ```ignore
//! let routing = Arc::new(RoutingResolver::new(cached, direct, soundcloud, niconico));
//! let stream = routing.resolve(&key, Priority::Interactive).await?;
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use url::Url;

use crate::audio::chunked::UrlRefresher;
use crate::domain::{
	PlaylistMeta, Priority, ResolveError, ResolvedStream, TrackKey, TrackKind, TrackMeta,
};
use crate::guild::query::Query;
use crate::resolver::cached::CachedResolver;
use crate::resolver::direct::DirectResolver;
use crate::resolver::niconico::{is_niconico_mylist_url, NiconicoResolver};
use crate::resolver::soundcloud::{is_soundcloud_page_url, SoundCloudResolver};
use crate::resolver::Resolver;

/// 音源の種類ごとに解決を振り分ける解決器。
///
/// 呼び出し方:
/// ```ignore
/// let routing = RoutingResolver::new(cached, direct, soundcloud, niconico);
/// let fresh = Resolver::refresh(&routing, &key, Some("251")).await?;
/// ```
pub struct RoutingResolver {
	cached: Arc<CachedResolver>,
	direct: Arc<DirectResolver>,
	soundcloud: Arc<SoundCloudResolver>,
	niconico: Arc<NiconicoResolver>,
}

impl RoutingResolver {
	/// 振り分け役を作る。
	///
	/// # 引数
	/// - `cached`: YouTube と Bandcamp の解決器 (ワーカーとキャッシュ)。検索とプレイリストもこちら
	/// - `direct`: 添付と直リンクの解決器
	/// - `soundcloud`: SoundCloud の曲の解決器 (`cached` と同じ `CachedResolver` を持つもの)
	/// - `niconico`: ニコニコ動画の曲の解決器 (`cached` と同じ `CachedResolver` を持つもの)
	///
	/// # 戻り値
	/// 振り分け役
	///
	/// # 例
	/// `let routing = RoutingResolver::new(cached, Arc::new(direct), Arc::new(soundcloud), Arc::new(niconico));`
	pub fn new(
		cached: Arc<CachedResolver>,
		direct: Arc<DirectResolver>,
		soundcloud: Arc<SoundCloudResolver>,
		niconico: Arc<NiconicoResolver>,
	) -> Self {
		Self {
			cached,
			direct,
			soundcloud,
			niconico,
		}
	}
}

#[async_trait]
impl Resolver for RoutingResolver {
	/// 種類に応じた解決器で解決する。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `priority`: ワーカーの待ち行列の段 (添付と直リンクでは使わない)
	///
	/// # 戻り値
	/// 解決結果
	///
	/// # エラー
	/// 振り分け先の解決器の失敗
	///
	/// # 例
	/// `let stream = routing.resolve(&key, Priority::Interactive).await?;`
	async fn resolve(
		&self,
		key: &TrackKey,
		priority: Priority,
	) -> Result<ResolvedStream, ResolveError> {
		match key.kind() {
			TrackKind::YouTube | TrackKind::Bandcamp => self.cached.resolve(key, priority).await,
			TrackKind::SoundCloud => self.soundcloud.resolve(key, priority).await,
			TrackKind::Niconico => self.niconico.resolve(key, priority).await,
			TrackKind::Attachment => self.direct.resolve_attachment(key, false).await,
			TrackKind::Direct => self.direct.resolve_direct(key).await,
		}
	}

	/// 種類に応じた解決器で、キャッシュを使わずに取り直す。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: YouTube・Bandcamp・SoundCloud で固定する形式 (添付と直リンクでは使わない)
	///
	/// # 戻り値
	/// 新しい解決結果。SoundCloud の HLS は断片の目録付き
	///
	/// # エラー
	/// 振り分け先の解決器の失敗
	///
	/// # 例
	/// `let fresh = Resolver::refresh(&routing, &key, Some("251")).await?;`
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		match key.kind() {
			TrackKind::YouTube | TrackKind::Bandcamp => {
				Resolver::refresh(self.cached.as_ref(), key, format_id).await
			}
			TrackKind::SoundCloud => self.soundcloud.refresh(key, format_id).await,
			TrackKind::Niconico => self.niconico.refresh(key, format_id).await,
			TrackKind::Attachment => self.direct.resolve_attachment(key, true).await,
			TrackKind::Direct => self.direct.resolve_direct(key).await,
		}
	}

	/// 目録を作らずに取り直す。SoundCloud だけ `SoundCloudResolver::refresh_without_index` へ渡す。
	///
	/// - SoundCloud 以外は `Resolver::refresh` と同じ (振り分けも同じ)
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: YouTube・Bandcamp・SoundCloud で固定する形式 (添付と直リンクでは使わない)
	///
	/// # 戻り値
	/// 新しい解決結果。SoundCloud の曲は目録なし
	///
	/// # エラー
	/// 振り分け先の解決器の失敗
	///
	/// # 例
	/// `let fresh = routing.refresh_without_index(&key, Some("hls_aac_160k")).await?;`
	async fn refresh_without_index(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		match key.kind() {
			TrackKind::SoundCloud => self.soundcloud.refresh_without_index(key, format_id).await,
			TrackKind::Niconico => self.niconico.refresh_without_index(key, format_id).await,
			_ => Resolver::refresh(self, key, format_id).await,
		}
	}

	/// 検索を `CachedResolver` へ渡す。
	///
	/// # 引数
	/// - `query`: 検索語
	/// - `priority`: 待ち行列の段
	///
	/// # 戻り値
	/// 先頭の 1 件
	///
	/// # エラー
	/// `CachedResolver::search` と同じ
	///
	/// # 例
	/// `let meta = routing.search("song", Priority::Interactive).await?;`
	async fn search(&self, query: &str, priority: Priority) -> Result<TrackMeta, ResolveError> {
		self.cached.search(query, priority).await
	}

	/// プレイリストの一覧を `CachedResolver` へ渡す。
	///
	/// # 引数
	/// - `url`: プレイリストの URL
	/// - `limit`: 返す上限件数
	///
	/// # 戻り値
	/// プレイリストの一覧
	///
	/// # エラー
	/// SoundCloud のプレイリストで SoundCloud の再生が無効なら `SoundCloudDisabled`、ニコニコ動画のマイリストで
	/// ニコニコ動画の再生が無効なら `NiconicoDisabled` (どちらもワーカーに渡さない)。
	/// そのほか `CachedResolver::flat_playlist` と同じ
	///
	/// # 例
	/// `let list = routing.flat_playlist(url, 50).await?;`
	async fn flat_playlist(&self, url: &str, limit: u32) -> Result<PlaylistMeta, ResolveError> {
		if is_soundcloud_page_url(url) {
			self.soundcloud.ensure_enabled()?;
		}
		if is_niconico_mylist_url(url) {
			self.niconico.ensure_enabled()?;
		}
		self.cached.flat_playlist(url, limit).await
	}

	/// 短縮リンクの展開を `SoundCloudResolver` へ渡す。
	///
	/// # 引数
	/// - `url`: 短縮リンクの URL
	///
	/// # 戻り値
	/// SoundCloud の曲かプレイリストの分類
	///
	/// # エラー
	/// `SoundCloudResolver::expand_short_link` と同じ
	///
	/// # 例
	/// `let query = routing.expand_short_link(&url).await?;`
	async fn expand_short_link(&self, url: &Url) -> Result<Query, ResolveError> {
		self.soundcloud.expand_short_link(url).await
	}

	/// 待機中のワーカーを温める。`CachedResolver` (ワーカーのプール) へ渡す。
	///
	/// - 添付・直リンクはワーカーを使わないため、温めるのはワーカーだけ
	///
	/// # 例
	/// `routing.warm_idle();`
	fn warm_idle(&self) {
		self.cached.warm_idle();
	}
}

#[async_trait]
impl UrlRefresher for RoutingResolver {
	/// 再生中の取り直しを振り分ける。
	///
	/// - SoundCloud は `SoundCloudResolver::refresh_url_only` (目録を作らず、一覧の URL だけを得る)
	/// - それ以外は `Resolver::refresh` (種類ごとの振り分けも同じ)
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: 最初の解決で得た形式
	///
	/// # 戻り値
	/// 新しい解決結果
	///
	/// # エラー
	/// `Resolver::refresh` または `SoundCloudResolver::refresh_url_only` と同じ
	///
	/// # 例
	/// `let fresh = UrlRefresher::refresh(&routing, &key, "251").await?;`
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		match key.kind() {
			TrackKind::SoundCloud => self.soundcloud.refresh_url_only(key, format_id).await,
			TrackKind::Niconico => self.niconico.refresh_url_only(key, format_id).await,
			_ => Resolver::refresh(self, key, Some(format_id)).await,
		}
	}
}

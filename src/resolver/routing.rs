//! 音源の種類ごとに解決を振り分ける `Resolver`。
//!
//! - `resolve` と `refresh` は `TrackKey::kind()` で振り分ける。YouTube と Bandcamp は `CachedResolver`
//!   (ワーカー)、添付と直リンクは `DirectResolver` (ワーカーを使わない) へ渡す
//! - 添付の `resolve` はキャッシュを使い、`refresh` はキャッシュを使わずに取り直す
//! - 直リンクは `resolve` も `refresh` も毎回確かめ直す (形式の指定は使わない)
//! - SoundCloud は解決器を組み込むまで、ワーカーにもキャッシュにも触れず対応外として返す
//! - `search` と `flat_playlist` は常に `CachedResolver` へ渡す
//!
//! 呼び出し方:
//! ```ignore
//! let routing = Arc::new(RoutingResolver::new(cached, direct));
//! let stream = routing.resolve(&key, Priority::Interactive).await?;
//! ```

use std::sync::Arc;

use async_trait::async_trait;

use crate::audio::chunked::UrlRefresher;
use crate::domain::{
	PlaylistMeta, Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey, TrackKind,
	TrackMeta,
};
use crate::resolver::cached::CachedResolver;
use crate::resolver::direct::DirectResolver;
use crate::resolver::Resolver;

/// SoundCloud の解決を断るときのエラーの文言。
const SOUNDCLOUD_UNSUPPORTED_MESSAGE: &str = "SoundCloud の解決には未対応です";

/// SoundCloud の曲を解決できないときのエラーを作る。
///
/// - SoundCloud の解決器を組み込むまでは対応外として返す。ワーカーにもキャッシュにも触れない
///   (SoundCloud の解決結果は `resolve_cache` に書かない)
///
/// # 戻り値
/// `UnsupportedUrl` のエラー
///
/// # 例
/// `return Err(soundcloud_unsupported());`
fn soundcloud_unsupported() -> ResolveError {
	ResolveError::Worker {
		code: ResolveErrorCode::UnsupportedUrl,
		message: SOUNDCLOUD_UNSUPPORTED_MESSAGE.to_owned(),
	}
}

/// 音源の種類ごとに解決を振り分ける解決器。
///
/// 呼び出し方:
/// ```ignore
/// let routing = RoutingResolver::new(cached, direct);
/// let fresh = Resolver::refresh(&routing, &key, Some("251")).await?;
/// ```
pub struct RoutingResolver {
	cached: Arc<CachedResolver>,
	direct: Arc<DirectResolver>,
}

impl RoutingResolver {
	/// 振り分け役を作る。
	///
	/// # 引数
	/// - `cached`: YouTube と Bandcamp の解決器 (ワーカーとキャッシュ)。検索とプレイリストもこちら
	/// - `direct`: 添付と直リンクの解決器
	///
	/// # 戻り値
	/// 振り分け役
	///
	/// # 例
	/// `let routing = RoutingResolver::new(Arc::new(cached), Arc::new(direct));`
	pub fn new(cached: Arc<CachedResolver>, direct: Arc<DirectResolver>) -> Self {
		Self { cached, direct }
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
			TrackKind::SoundCloud => Err(soundcloud_unsupported()),
			TrackKind::Attachment => self.direct.resolve_attachment(key, false).await,
			TrackKind::Direct => self.direct.resolve_direct(key).await,
		}
	}

	/// 種類に応じた解決器で、キャッシュを使わずに取り直す。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: YouTube と Bandcamp で固定する形式 (添付と直リンクでは使わない)
	///
	/// # 戻り値
	/// 新しい解決結果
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
			TrackKind::SoundCloud => Err(soundcloud_unsupported()),
			TrackKind::Attachment => self.direct.resolve_attachment(key, true).await,
			TrackKind::Direct => self.direct.resolve_direct(key).await,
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
	/// `CachedResolver::flat_playlist` と同じ
	///
	/// # 例
	/// `let list = routing.flat_playlist(url, 50).await?;`
	async fn flat_playlist(&self, url: &str, limit: u32) -> Result<PlaylistMeta, ResolveError> {
		self.cached.flat_playlist(url, limit).await
	}
}

#[async_trait]
impl UrlRefresher for RoutingResolver {
	/// 再生中の取り直しを `Resolver::refresh` へ委譲する (種類ごとの振り分けも同じ)。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: 最初の解決で得た形式
	///
	/// # 戻り値
	/// 新しい解決結果
	///
	/// # エラー
	/// `Resolver::refresh` と同じ
	///
	/// # 例
	/// `let fresh = UrlRefresher::refresh(&routing, &key, "251").await?;`
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: &str,
	) -> Result<ResolvedStream, ResolveError> {
		Resolver::refresh(self, key, Some(format_id)).await
	}
}

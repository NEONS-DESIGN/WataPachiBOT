//! 曲の解決。Python ワーカーとの通信を扱う。
//! - `Resolver` が上位層から見た解決の入口
//! - 実装は `cached::CachedResolver`。SQLite のキャッシュを見てから `WorkerPool` へ渡す
//! - 添付と直リンクは `direct::DirectResolver` が Rust の中で解決する。`routing::RoutingResolver` が
//!   音源の種類で振り分ける
//! - ニコニコ動画は `niconico::NiconicoResolver` がワーカーで解決し、暗号化した断片の目録を付ける
//! - SoundCloud は `soundcloud::SoundCloudResolver` がワーカーで解決し、断片の目録を付ける。
//!   短縮リンクは `soundcloud::ShortLinkExpander` が行き先を問い合わせる

use async_trait::async_trait;
use url::Url;

use crate::domain::{
	PlaylistMeta, Priority, ResolveError, ResolveErrorCode, ResolvedStream, TrackKey, TrackMeta,
};
use crate::guild::query::Query;

pub mod cached;
pub mod direct;
pub mod hls_attach;
pub mod niconico;
pub mod pool;
pub mod process;
pub mod protocol;
pub mod routing;
pub mod single_flight;
pub mod soundcloud;

/// 短縮リンクを扱わない解決器が返すエラーの文言。
const SHORT_LINK_UNSUPPORTED_MESSAGE: &str = "短縮リンクの展開には対応していません";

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
/// `return Err(coded(ResolveErrorCode::UnsupportedUrl, "理由"));`
pub(crate) fn coded(code: ResolveErrorCode, message: impl Into<String>) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.into(),
	}
}

/// 動画の解決。再生経路とコマンド処理が使う。
///
/// 呼び出し方:
/// ```ignore
/// let stream = resolver.resolve(&key, Priority::Interactive).await?;
/// ```
#[async_trait]
pub trait Resolver: Send + Sync {
	/// 再生用のストリームを得る。キャッシュが使えればワーカーを呼ばない。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `priority`: 待ち行列の段
	///
	/// # 戻り値
	/// 解決結果。`filesize` は常に埋まっている (ライブなど長さの無いものは 0)
	///
	/// # エラー
	/// ワーカーの失敗、タイムアウト、ワーカーの不在、応答の不正
	async fn resolve(
		&self,
		key: &TrackKey,
		priority: Priority,
	) -> Result<ResolvedStream, ResolveError>;

	/// キャッシュを使わずに取り直す。
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果。キャッシュも更新する (SoundCloud の HLS の解決結果はキャッシュに書かない)
	///
	/// # エラー
	/// `resolve` と同じ
	///
	/// # 例
	/// `let fresh = resolver.refresh(&key, Some("251")).await?;`
	async fn refresh(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError>;

	/// キャッシュを使わずに取り直す。SoundCloud の断片の目録は作らない。PipeInput で流し直す前の取り直しに使う。
	///
	/// - 既定の実装は `refresh` へ委ねる。目録を作るのは `RoutingResolver` の SoundCloud の曲だけなので、
	///   それ以外の音源は `refresh` と同じ結果になる
	///
	/// # 引数
	/// - `key`: 曲の識別子
	/// - `format_id`: Some なら同じ形式に固定する
	///
	/// # 戻り値
	/// 新しい解決結果。SoundCloud の曲では `hls` は None
	///
	/// # エラー
	/// `refresh` と同じ (目録の作成の失敗は起きない)
	///
	/// # 例
	/// `let fresh = resolver.refresh_without_index(&key, Some("hls_aac_160k")).await?;`
	async fn refresh_without_index(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> Result<ResolvedStream, ResolveError> {
		self.refresh(key, format_id).await
	}

	/// 検索語から先頭の 1 件を得る。
	///
	/// # 引数
	/// - `query`: 検索語 (キャッシュの鍵には NFKC と小文字化をかけて使う)
	/// - `priority`: 待ち行列の段
	///
	/// # エラー
	/// ワーカーの失敗など。結果が 0 件なら `NotFound`
	async fn search(&self, query: &str, priority: Priority) -> Result<TrackMeta, ResolveError>;

	/// プレイリストの一覧を得る。
	///
	/// - ワーカーが持ち時間のうちに読み切れなかった長いプレイリストは、途中までの一覧になる
	///   (`limit` より少なくても全件とは限らない)
	///
	/// # 引数
	/// - `url`: プレイリストの URL
	/// - `limit`: 返す上限件数
	///
	/// # エラー
	/// ワーカーの失敗など
	async fn flat_playlist(&self, url: &str, limit: u32) -> Result<PlaylistMeta, ResolveError>;

	/// SoundCloud の短縮リンク (`https://on.soundcloud.com/<コード>`) の行き先を得る。
	///
	/// - 既定の実装は対応外として `UnsupportedUrl` を返す。短縮リンクを直すのは `RoutingResolver` だけ
	///
	/// # 引数
	/// - `url`: `query::classify` が `Query::SoundCloudShortLink` として返した URL
	///
	/// # 戻り値
	/// 行き先の分類。SoundCloud の曲 (`Query::Track`) かプレイリスト (`Query::Playlist`) だけ
	///
	/// # エラー
	/// 行き先が SoundCloud の曲でもプレイリストでもない、転送でない応答は `UnsupportedUrl`、短縮リンクが無い (404・410) なら
	/// `NotFound`、送受信の失敗・429・5xx は `Internal`、上限時間を過ぎたら `Timeout`、SoundCloud の再生が無効なら
	/// `SoundCloudDisabled`。既定の実装は常に `UnsupportedUrl`
	///
	/// # 例
	/// `let query = resolver.expand_short_link(&url).await?;`
	async fn expand_short_link(&self, url: &Url) -> Result<Query, ResolveError> {
		let _ = url;
		Err(coded(
			ResolveErrorCode::UnsupportedUrl,
			SHORT_LINK_UNSUPPORTED_MESSAGE,
		))
	}

	/// 待機中のワーカーを温める。投げっぱなしで、待たず、結果も返さない。
	///
	/// - 人がこれから使いそうなとき (Bot が待機中のギルドの VC に人が入ったときなど) に呼ぶ。
	///   ワーカーは放置の後の接続の張り直しと、覚えていないプレイヤーの URL の取得を先に済ませる
	/// - 何度呼んでもよい。短い間の重複はプールがまとめ、混んでいれば何もしない
	/// - 既定の実装は何もしない。ワーカーを持つ解決器 (`CachedResolver` と、それを持つ `RoutingResolver`) が実装する
	/// - async の文脈から呼ぶこと (Tokio のランタイムの中。中で待つことは無い)
	///
	/// # 例
	/// `resolver.warm_idle();`
	fn warm_idle(&self) {}
}

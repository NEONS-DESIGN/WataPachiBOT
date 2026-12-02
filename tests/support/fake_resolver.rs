//! 試験用の解決器。動画 ID ごとに結果を指定し、完了を保留して後から解放できる。
#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::watch;
use url::Url;
use watapachi_bot::domain::{
	PlaylistMeta, Priority, ResolveError, ResolvedStream, TrackKey, TrackMeta,
};
use watapachi_bot::guild::query::Query;
use watapachi_bot::resolver::Resolver;

type ResolveResult = Result<ResolvedStream, ResolveError>;

#[derive(Default)]
struct State {
	results: HashMap<TrackKey, ResolveResult>,
	/// 動画 ID ごとに、`resolve` と `refresh` が先に順に返す結果。尽きたら `results` を使う。
	sequences: HashMap<TrackKey, VecDeque<ResolveResult>>,
	/// `refresh` の呼び出し (動画 ID、形式) を呼ばれた順に持つ。
	refresh_calls: Vec<(TrackKey, Option<String>)>,
	/// `refresh_without_index` の呼び出し (動画 ID、形式) を呼ばれた順に持つ。
	refresh_without_index_calls: Vec<(TrackKey, Option<String>)>,
	/// 保留中の動画 ID。値が true になったら解放済み。
	holds: HashMap<TrackKey, watch::Sender<bool>>,
	/// 検索語ごとの `search` の結果。
	searches: HashMap<String, Result<TrackMeta, ResolveError>>,
	/// URL ごとの `flat_playlist` の結果。
	playlists: HashMap<String, Result<PlaylistMeta, ResolveError>>,
	/// `resolve` の呼び出し (動画 ID、優先度) を呼ばれた順に持つ。
	resolve_calls: Vec<(TrackKey, Priority)>,
	/// `flat_playlist` の呼び出し (URL、上限件数) を呼ばれた順に持つ。
	playlist_calls: Vec<(String, u32)>,
	/// 短縮リンクの URL ごとの `expand_short_link` の結果。
	short_links: HashMap<String, Result<Query, ResolveError>>,
	/// `expand_short_link` の呼び出し (URL) を呼ばれた順に持つ。
	short_link_calls: Vec<String>,
	/// 動画 ID ごとに、`resolve` と `refresh` と `refresh_without_index` が結果を返さずに panic する残りの回数。
	panics: HashMap<TrackKey, usize>,
}

/// 結果を指定できる偽の `Resolver`。`clone` したものは状態を共有する。
///
/// - 結果が未指定の動画 ID は `NotFound` で失敗する
/// - `resolve` は呼ばれた時点 (保留で待つ前) に呼び出しを記録する
/// - `refresh` は `resolve` と同じ結果を返す。保留はしないが、呼び出しは `refresh_calls` に記録する
/// - `refresh_without_index` も `resolve` と同じ結果を返し、呼び出しは `refresh_without_index_calls` に記録する
/// - `push_results` で指定した結果は、`resolve` と `refresh` が呼ばれた順に 1 つずつ先に返す
/// - `search` と `flat_playlist` は未指定なら `Unavailable` を返す
/// - `flat_playlist` は本物のワーカーと同じく、要素を `limit` 件までに切り詰めて返す
/// - `expand_short_link` は未指定なら `Unavailable` を返す
/// - `panic_next` で指定した回数だけ、`resolve` と `refresh` と `refresh_without_index` が panic する
///   (呼び出しは記録してから、保留の後に panic する)
///
/// 呼び出し方:
/// ```ignore
/// let resolver = FakeResolver::default();
/// resolver.set_result(&id, Ok(stream));
/// resolver.hold(&id);
/// // resolve は release まで待つ
/// resolver.release(&id);
/// assert_eq!(resolver.resolve_calls(), vec![(id, Priority::Interactive)]);
/// ```
#[derive(Clone, Default)]
pub struct FakeResolver {
	state: Arc<Mutex<State>>,
}

impl FakeResolver {
	/// 動画 ID に対する結果を指定する。
	pub fn set_result(&self, key: &TrackKey, result: ResolveResult) {
		if let Ok(mut s) = self.state.lock() {
			s.results.insert(key.clone(), result);
		}
	}

	/// 動画 ID に対して、`resolve` と `refresh` が順に返す結果を足す。尽きたら `set_result` の結果に戻る。
	pub fn push_results(&self, key: &TrackKey, results: Vec<ResolveResult>) {
		if let Ok(mut s) = self.state.lock() {
			s.sequences.entry(key.clone()).or_default().extend(results);
		}
	}

	/// これまでの `refresh` の呼び出しを、呼ばれた順に返す。
	pub fn refresh_calls(&self) -> Vec<(TrackKey, Option<String>)> {
		self.state
			.lock()
			.map(|s| s.refresh_calls.clone())
			.unwrap_or_default()
	}

	/// これまでの `refresh_without_index` の呼び出しを、呼ばれた順に返す。
	pub fn refresh_without_index_calls(&self) -> Vec<(TrackKey, Option<String>)> {
		self.state
			.lock()
			.map(|s| s.refresh_without_index_calls.clone())
			.unwrap_or_default()
	}

	/// 動画の `resolve` と `refresh` と `refresh_without_index` の呼び出しの合計。
	pub fn resolve_count(&self, key: &TrackKey) -> usize {
		self.state
			.lock()
			.map(|s| {
				s.resolve_calls.iter().filter(|(id, _)| id == key).count()
					+ s.refresh_calls.iter().filter(|(id, _)| id == key).count()
					+ s.refresh_without_index_calls
						.iter()
						.filter(|(id, _)| id == key)
						.count()
			})
			.unwrap_or_default()
	}

	/// 検索語に対する `search` の結果を指定する。
	pub fn set_search(&self, query: &str, result: Result<TrackMeta, ResolveError>) {
		if let Ok(mut s) = self.state.lock() {
			s.searches.insert(query.to_string(), result);
		}
	}

	/// URL に対する `flat_playlist` の結果を指定する。
	pub fn set_playlist(&self, url: &str, result: Result<PlaylistMeta, ResolveError>) {
		if let Ok(mut s) = self.state.lock() {
			s.playlists.insert(url.to_string(), result);
		}
	}

	/// 短縮リンクの URL に対する `expand_short_link` の結果を指定する。
	pub fn set_short_link(&self, url: &str, result: Result<Query, ResolveError>) {
		if let Ok(mut s) = self.state.lock() {
			s.short_links.insert(url.to_string(), result);
		}
	}

	/// これまでの `expand_short_link` の呼び出しを、呼ばれた順に返す。
	pub fn short_link_calls(&self) -> Vec<String> {
		self.state
			.lock()
			.map(|s| s.short_link_calls.clone())
			.unwrap_or_default()
	}

	/// これまでの `resolve` の呼び出しを、呼ばれた順に返す。
	pub fn resolve_calls(&self) -> Vec<(TrackKey, Priority)> {
		self.state
			.lock()
			.map(|s| s.resolve_calls.clone())
			.unwrap_or_default()
	}

	/// これまでの `flat_playlist` の呼び出しを、呼ばれた順に返す。
	pub fn playlist_calls(&self) -> Vec<(String, u32)> {
		self.state
			.lock()
			.map(|s| s.playlist_calls.clone())
			.unwrap_or_default()
	}

	/// 動画 ID の次の `resolve` (または `refresh`、`refresh_without_index`) を、結果を返さずに panic させる。
	///
	/// - 呼ぶたびに panic させる回数を 1 つ足す。尽きたら指定済みの結果に戻る
	/// - ロックを放してから panic する (状態は汚さない)
	///
	/// # 呼び出し例
	/// ```ignore
	/// resolver.panic_next(&id);
	/// resolver.panic_next(&id); // 次の 2 回が panic する
	/// ```
	pub fn panic_next(&self, key: &TrackKey) {
		if let Ok(mut s) = self.state.lock() {
			*s.panics.entry(key.clone()).or_default() += 1;
		}
	}

	/// 動画 ID の `resolve` を保留する。`release` まで完了しない。
	pub fn hold(&self, key: &TrackKey) {
		if let Ok(mut s) = self.state.lock() {
			let (tx, _rx) = watch::channel(false);
			s.holds.insert(key.clone(), tx);
		}
	}

	/// 保留している `resolve` のうち、まだ待っている (呼び出し側が捨てていない) ものの数。
	pub fn waiting(&self, key: &TrackKey) -> usize {
		self.state
			.lock()
			.ok()
			.and_then(|s| s.holds.get(key).map(watch::Sender::receiver_count))
			.unwrap_or(0)
	}

	/// 保留を解く。待っていた `resolve` は指定済みの結果を返す。
	pub fn release(&self, key: &TrackKey) {
		if let Ok(mut s) = self.state.lock() {
			if let Some(tx) = s.holds.remove(key) {
				tx.send_replace(true);
			}
		}
	}

	/// 指定済みの結果を返す。順に返す結果が残っていればそれを先に返す。未指定なら `NotFound`。
	///
	/// # Panics
	/// `panic_next` の回数が残っていれば、1 つ減らしてから panic する (処理の異常終了の再現)。
	fn lookup(&self, key: &TrackKey) -> ResolveResult {
		let panics = self.state.lock().ok().is_some_and(|mut s| {
			match s.panics.get_mut(key).filter(|left| **left > 0) {
				Some(left) => {
					*left -= 1;
					true
				}
				None => false,
			}
		});
		if panics {
			panic!("FakeResolver の panic_next による異常終了: {}", key.0);
		}
		let found = self.state.lock().ok().and_then(|mut s| {
			let queued = s.sequences.get_mut(key).and_then(|queue| queue.pop_front());
			queued.or_else(|| s.results.get(key).cloned())
		});
		found.unwrap_or_else(|| {
			Err(ResolveError::Worker {
				code: watapachi_bot::domain::ResolveErrorCode::NotFound,
				message: "FakeResolver に結果が指定されていません".to_string(),
			})
		})
	}
}

#[async_trait]
impl Resolver for FakeResolver {
	async fn resolve(&self, key: &TrackKey, priority: Priority) -> ResolveResult {
		let mut hold = self.state.lock().ok().and_then(|mut s| {
			s.resolve_calls.push((key.clone(), priority));
			s.holds.get(key).map(|tx| tx.subscribe())
		});
		if let Some(rx) = hold.as_mut() {
			// 送信側が先に消えても (release 済み)、値は残るので待ちは解ける
			let _ = rx.wait_for(|released| *released).await;
		}
		self.lookup(key)
	}

	async fn refresh(&self, key: &TrackKey, format_id: Option<&str>) -> ResolveResult {
		if let Ok(mut s) = self.state.lock() {
			s.refresh_calls
				.push((key.clone(), format_id.map(str::to_owned)));
		}
		self.lookup(key)
	}

	async fn refresh_without_index(
		&self,
		key: &TrackKey,
		format_id: Option<&str>,
	) -> ResolveResult {
		if let Ok(mut s) = self.state.lock() {
			s.refresh_without_index_calls
				.push((key.clone(), format_id.map(str::to_owned)));
		}
		self.lookup(key)
	}

	async fn search(&self, query: &str, _priority: Priority) -> Result<TrackMeta, ResolveError> {
		self.state
			.lock()
			.ok()
			.and_then(|s| s.searches.get(query).cloned())
			.unwrap_or(Err(ResolveError::Unavailable))
	}

	async fn flat_playlist(&self, url: &str, limit: u32) -> Result<PlaylistMeta, ResolveError> {
		let found = self.state.lock().ok().and_then(|mut s| {
			s.playlist_calls.push((url.to_string(), limit));
			s.playlists.get(url).cloned()
		});
		let mut playlist = found.unwrap_or(Err(ResolveError::Unavailable))?;
		playlist.entries.truncate(limit as usize);
		Ok(playlist)
	}

	async fn expand_short_link(&self, url: &Url) -> Result<Query, ResolveError> {
		self.state
			.lock()
			.ok()
			.and_then(|mut s| {
				s.short_link_calls.push(url.to_string());
				s.short_links.get(url.as_str()).cloned()
			})
			.unwrap_or(Err(ResolveError::Unavailable))
	}
}

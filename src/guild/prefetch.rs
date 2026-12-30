//! 先読みの状態。
//! - キューの先頭から `playback.prefetch_tracks` 曲を、1 曲ずつ順に解決する (`Priority::Prefetch`)
//! - 先頭の 1 曲は解決が済んだら `preload` で準備する。2 曲目以降は解決までにとどめる
//! - ここは状態と次の一手の判断だけを持つ。解決と `preload` の呼び出しはアクターが行う
//! - 接続を待つ間に、すぐ再生する曲を先に解決する (先行の解決、`Priority::Interactive`)。
//!   結果は先読みの結果と同じく預かり、接続の後の再生で使う。解決中なら、再生はその結果を待つ
//! - 呼び出し: `let plan = prefetcher.plan(&upcoming);` の後に、`plan.preload` を準備し `plan.resolve` を解決する

use std::collections::{HashMap, HashSet};

use crate::audio::backend::TrackId;
use crate::domain::{ResolveError, ResolvedStream, TrackKey};

/// 解決で分かった、再生を始めるときに曲へ当てる情報。
///
/// - 準備 (`preload`) から再生の開始まで、ストリームの代わりに持ち回る
/// - 呼び出し: `let started = StartedStream::of(&stream);`
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartedStream {
	/// 再生した形式 (`format_id`)。曲の失敗の後の取り直しで同じ形式に固定する。
	pub format_id: String,
	/// 再生中のカードに載せる画像の URL。
	pub thumbnail: Option<String>,
	/// 解決で分かった長さの秒数。一覧の要素に長さが無かった曲 (Bandcamp のアルバムの曲など) に当てる。
	pub duration_s: Option<u32>,
	/// 解決で分かった題名。SoundCloud の曲の仮の題名 (プレイリストの要素の URL の名前など) を替えるのに使う。
	pub title: String,
	/// 解決で分かった曲のページの URL。SoundCloud の番号の形の曲の、再生中のカードのリンクに使う。
	pub webpage_url: Option<String>,
}

impl StartedStream {
	/// ストリームから再生の開始に使う情報を写す。
	///
	/// # 引数
	/// - `stream`: 解決したストリーム
	///
	/// # 戻り値
	/// 形式、画像の URL、長さ、題名、曲のページの URL
	///
	/// # 呼び出し例
	/// ```ignore
	/// let started = StartedStream::of(&stream);
	/// ```
	pub fn of(stream: &ResolvedStream) -> Self {
		Self {
			format_id: stream.format_id.clone(),
			thumbnail: stream.thumbnail.clone(),
			duration_s: stream.duration_s,
			title: stream.title.clone(),
			webpage_url: stream.webpage_url.clone(),
		}
	}
}

/// `plan` が返す次の一手。
#[derive(Debug, Default, PartialEq)]
pub(crate) struct PrefetchPlan {
	/// `preload` で準備する曲 (キューの先頭)。
	pub preload: Option<ResolvedStream>,
	/// 次に解決する曲。返した時点で解決中として記録する。
	pub resolve: Option<TrackKey>,
	/// キューの先頭の並びから外れたため、解決中の記録から外した曲。呼び出し側はその先読みの解決を止める。
	pub abandoned: Option<TrackKey>,
}

/// 先読みの状態。
#[derive(Debug)]
pub(crate) struct Prefetcher {
	/// 先読みする曲数。
	depth: u32,
	/// 解決済みのストリーム。キューの先頭から外れた曲は `plan` で捨てる。
	resolved: HashMap<TrackKey, ResolvedStream>,
	/// 先読みの解決に失敗した曲。再生するときに通常の優先度で解決し直す。
	failed: HashSet<TrackKey>,
	/// 解決中の曲。同時に 1 曲まで。
	in_flight: Option<TrackKey>,
	/// `preload` 済みの曲とその識別子、解決で分かった情報。
	preloaded: Option<(TrackKey, TrackId, StartedStream)>,
	/// `preload` に失敗した曲。同じ曲で繰り返さない。
	preload_failed: Option<TrackKey>,
	/// 先行の解決 (接続を待つ間に始めた、すぐ再生する曲の解決) の最中の曲。同時に 1 曲まで。
	early: Option<TrackKey>,
}

impl Prefetcher {
	/// 空の状態を作る。
	///
	/// # 引数
	/// - `depth`: 先読みする曲数 (`playback.prefetch_tracks`)
	///
	/// # 戻り値
	/// 何も持たない `Prefetcher`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let prefetcher = Prefetcher::new(config.playback.prefetch_tracks);
	/// ```
	pub fn new(depth: u32) -> Self {
		Self {
			depth,
			resolved: HashMap::new(),
			failed: HashSet::new(),
			in_flight: None,
			preloaded: None,
			preload_failed: None,
			early: None,
		}
	}

	/// 先読みする曲数。キューの先頭から何曲を読むかに使う。
	///
	/// # 戻り値
	/// 曲数
	///
	/// # 呼び出し例
	/// ```ignore
	/// let upcoming = queue::peek(c, guild, prefetcher.depth())?;
	/// ```
	pub fn depth(&self) -> u32 {
		self.depth
	}

	/// 解決済みのストリームを預ける (`?p` の動画 URL の解決結果など)。
	///
	/// - キューの先頭の範囲に無い曲は、次の `plan` で捨てる
	///
	/// # 引数
	/// - `stream`: 解決済みのストリーム
	///
	/// # 呼び出し例
	/// ```ignore
	/// prefetcher.stash(stream);
	/// ```
	pub fn stash(&mut self, stream: ResolvedStream) {
		self.failed.remove(&stream.key);
		self.resolved.insert(stream.key.clone(), stream);
	}

	/// 再生を始める曲の解決結果を取り出す。
	///
	/// # 引数
	/// - `key`: 再生を始める曲
	///
	/// # 戻り値
	/// 解決済みならそのストリーム。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(stream) = prefetcher.take_stream(&item.key) { ... }
	/// ```
	pub fn take_stream(&mut self, key: &TrackKey) -> Option<ResolvedStream> {
		self.failed.remove(key);
		self.resolved.remove(key)
	}

	/// 再生を始める曲が `preload` 済みなら、その識別子と解決で分かった情報を取り出す。
	///
	/// - 違う曲の `preload` は残す
	///
	/// # 引数
	/// - `key`: 再生を始める曲
	///
	/// # 戻り値
	/// `preload` 済みならその識別子と、形式・画像の URL・長さ。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some((track, started)) = prefetcher.take_preloaded(&item.key) { ... }
	/// ```
	pub fn take_preloaded(&mut self, key: &TrackKey) -> Option<(TrackId, StartedStream)> {
		match self.preloaded.take() {
			Some((id, track, started)) if id == *key => Some((track, started)),
			other => {
				self.preloaded = other;
				None
			}
		}
	}

	/// `preload` 済みの曲が次の曲でなくなっていれば、その記録を消して識別子を返す。
	///
	/// - 呼び出し側はこの識別子をバックエンドで捨てる (`drop_preloaded`)
	/// - `head` が None (次の曲が無い) なら、`preload` 済みの曲はすべて古い
	///
	/// # 引数
	/// - `head`: キューの先頭 (次の曲) の動画 ID
	///
	/// # 戻り値
	/// 古くなった `preload` の識別子。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(track) = prefetcher.take_stale_preload(upcoming.first()) { ... }
	/// ```
	pub fn take_stale_preload(&mut self, head: Option<&TrackKey>) -> Option<TrackId> {
		match &self.preloaded {
			Some((id, track, _)) if Some(id) != head => {
				let track = *track;
				self.preloaded = None;
				Some(track)
			}
			_ => None,
		}
	}

	/// `preload` 済みの曲があるか。
	///
	/// # 戻り値
	/// あれば true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if prefetcher.has_preloaded() { ... }
	/// ```
	pub fn has_preloaded(&self) -> bool {
		self.preloaded.is_some()
	}

	/// 先行の解決を始めてよいかを決め、よければ解決中として記録する。
	///
	/// - すでに解決済み、同じ曲の先行の解決の最中、または失敗した曲なら始めない (失敗した曲は再生するときに解決し直す)
	///
	/// # 引数
	/// - `key`: すぐ再生する曲
	///
	/// # 戻り値
	/// 始めるなら true (呼び出し側が解決を起動する)
	///
	/// # 呼び出し例
	/// ```ignore
	/// if prefetcher.begin_early(&item.key) { /* 解決を起動する */ }
	/// ```
	pub fn begin_early(&mut self, key: &TrackKey) -> bool {
		if self.resolved.contains_key(key)
			|| self.failed.contains(key)
			|| self.early.as_ref() == Some(key)
		{
			return false;
		}
		self.early = Some(key.clone());
		true
	}

	/// 曲の先行の解決の最中か。再生を始めるときに、解決を重ねずに結果を待つかを決める。
	///
	/// # 引数
	/// - `key`: 再生を始める曲
	///
	/// # 戻り値
	/// 先行の解決の最中なら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if prefetcher.is_early(&key) { return Next::Stay; }
	/// ```
	pub fn is_early(&self, key: &TrackKey) -> bool {
		self.early.as_ref() == Some(key)
	}

	/// 解決結果が先行の解決のものなら、その記録を消して true を返す。
	///
	/// # 引数
	/// - `key`: 解決した曲
	///
	/// # 戻り値
	/// 先行の解決の結果なら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// let early = prefetcher.take_early(&key);
	/// ```
	pub fn take_early(&mut self, key: &TrackKey) -> bool {
		let early = self.is_early(key);
		if early {
			self.early = None;
		}
		early
	}

	/// 先読みの解決結果を受け取る。
	///
	/// # 引数
	/// - `key`: 解決した曲
	/// - `result`: 解決結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// prefetcher.complete(key, result);
	/// let plan = prefetcher.plan(&upcoming);
	/// ```
	pub fn complete(&mut self, key: TrackKey, result: Result<ResolvedStream, ResolveError>) {
		if self.in_flight.as_ref() == Some(&key) {
			self.in_flight = None;
		}
		match result {
			Ok(stream) => {
				self.failed.remove(&key);
				self.resolved.insert(key, stream);
			}
			Err(_) => {
				self.failed.insert(key);
			}
		}
	}

	/// キューの先頭の並びから、次の一手を決める。
	///
	/// - 並びに無い曲の解決結果と失敗の記録を捨てる
	/// - 準備の失敗の記録は、先頭の曲が替わったら捨てる (ループで同じ曲が先頭に戻ったとき、もう一度準備を試す)
	/// - 解決中の曲が並びから外れていたら (シャッフル、削除、`?pnow` など)、解決中の記録から外して `abandoned` で返す。
	///   古い解決の終わりを待たずに、新しい先頭の解決を始めるため。遅れて届いた結果は並びに無ければ次の `plan` で捨てる
	/// - 先頭の曲が解決済みで、まだ何も `preload` していなければ、`preload` を求める
	/// - 解決中の曲が無ければ、並びの順で最初の未解決の曲を解決中にして返す。先行の解決の最中の曲は除く
	///
	/// # 引数
	/// - `upcoming`: キューの先頭から `depth` 曲の動画 ID (並び順)
	///
	/// # 戻り値
	/// 準備する曲と解決する曲。どちらも無ければ空の `PrefetchPlan`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let plan = prefetcher.plan(&[next, after_next]);
	/// ```
	pub fn plan(&mut self, upcoming: &[TrackKey]) -> PrefetchPlan {
		self.resolved.retain(|id, _| upcoming.contains(id));
		self.failed.retain(|id| upcoming.contains(id));
		let abandoned = self.in_flight.take_if(|id| !upcoming.contains(id));
		if self.preload_failed.as_ref() != upcoming.first() {
			self.preload_failed = None;
		}
		let preload = upcoming.first().and_then(|head| {
			let blocked = self.preloaded.is_some() || self.preload_failed.as_ref() == Some(head);
			if blocked {
				None
			} else {
				self.resolved.get(head).cloned()
			}
		});
		let resolve = if self.in_flight.is_some() {
			None
		} else {
			upcoming
				.iter()
				.find(|id| {
					!self.resolved.contains_key(*id)
						&& !self.failed.contains(*id)
						&& self.early.as_ref() != Some(*id)
				})
				.cloned()
		};
		if let Some(id) = &resolve {
			self.in_flight = Some(id.clone());
		}
		PrefetchPlan {
			preload,
			resolve,
			abandoned,
		}
	}

	/// `preload` の成功を記録する。
	///
	/// # 引数
	/// - `key`: 準備した曲
	/// - `track`: バックエンドが割り当てた識別子
	/// - `started`: 準備したストリームの形式・画像の URL・長さ (再生を始めるときに曲へ当てる)
	///
	/// # 呼び出し例
	/// ```ignore
	/// prefetcher.mark_preloaded(key, track, StartedStream::of(&stream));
	/// ```
	pub fn mark_preloaded(&mut self, key: TrackKey, track: TrackId, started: StartedStream) {
		self.preloaded = Some((key, track, started));
	}

	/// `preload` の失敗、または準備しない曲 (ライブ配信、PipeInput の曲) を記録する。
	/// 同じ曲では `preload` を求めなくなる。解決の結果は残す
	///
	/// # 引数
	/// - `key`: 準備に失敗した、または準備しない曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// prefetcher.mark_preload_failed(key);
	/// ```
	pub fn mark_preload_failed(&mut self, key: TrackKey) {
		self.preload_failed = Some(key);
	}

	/// すべて捨てる (退出したとき)。
	///
	/// # 呼び出し例
	/// ```ignore
	/// prefetcher.clear();
	/// ```
	pub fn clear(&mut self) {
		*self = Self::new(self.depth);
	}
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;

	use super::*;

	/// 試験で `preload` した形式。
	const FORMAT: &str = "251";

	fn id(c: char) -> TrackKey {
		TrackKey(c.to_string().repeat(11))
	}

	/// 試験で `preload` した曲の情報。
	fn started() -> StartedStream {
		StartedStream {
			format_id: FORMAT.to_owned(),
			thumbnail: None,
			duration_s: None,
			title: String::new(),
			webpage_url: None,
		}
	}

	fn stream(c: char) -> ResolvedStream {
		ResolvedStream {
			key: id(c),
			title: c.to_string(),
			duration_s: None,
			url: String::new(),
			http_headers: BTreeMap::new(),
			filesize: 0,
			format_id: String::new(),
			expires_at: None,
			available_at: None,
			is_live: false,
			protocol: "https".to_string(),
			thumbnail: None,
			webpage_url: None,
			hls: None,
			hls_cookie: None,
		}
	}

	#[test]
	fn resolves_one_at_a_time_in_order_then_preloads_head() {
		let mut p = Prefetcher::new(2);
		let upcoming = [id('b'), id('c')];
		assert_eq!(p.plan(&upcoming).resolve, Some(id('b')));
		// 解決中は次を始めない
		assert_eq!(p.plan(&upcoming), PrefetchPlan::default());

		p.complete(id('b'), Ok(stream('b')));
		let plan = p.plan(&upcoming);
		assert_eq!(plan.preload, Some(stream('b')));
		assert_eq!(plan.resolve, Some(id('c')));
		p.mark_preloaded(id('b'), TrackId(5), started());

		p.complete(id('c'), Ok(stream('c')));
		assert_eq!(p.plan(&upcoming), PrefetchPlan::default());
		assert_eq!(p.take_preloaded(&id('c')), None);
		assert_eq!(p.take_preloaded(&id('b')), Some((TrackId(5), started())));
	}

	#[test]
	fn in_flight_dropped_from_queue_does_not_block_new_head() {
		let mut p = Prefetcher::new(2);
		assert_eq!(p.plan(&[id('b'), id('c')]).resolve, Some(id('b')));
		// シャッフルで b が並びから外れても、b の解決の終わりを待たずに新しい先頭を解決する
		let plan = p.plan(&[id('d'), id('c')]);
		assert_eq!(plan.abandoned, Some(id('b')));
		assert_eq!(plan.resolve, Some(id('d')));
		// 遅れて届いた b の結果は d の解決中の記録を消さず、並びに無いので次の plan で捨てる
		p.complete(id('b'), Ok(stream('b')));
		assert_eq!(p.plan(&[id('d'), id('c')]), PrefetchPlan::default());
		assert_eq!(p.take_stream(&id('b')), None);
	}

	#[test]
	fn failures_are_not_retried_and_dropped_items_are_forgotten() {
		let mut p = Prefetcher::new(2);
		assert_eq!(p.plan(&[id('b')]).resolve, Some(id('b')));
		p.complete(id('b'), Err(ResolveError::Timeout));
		assert_eq!(p.plan(&[id('b')]), PrefetchPlan::default());

		p.stash(stream('x'));
		p.plan(&[id('b')]);
		assert_eq!(p.take_stream(&id('x')), None);
	}

	#[test]
	fn preload_failure_is_forgotten_when_head_changes() {
		let mut p = Prefetcher::new(2);
		p.complete(id('b'), Ok(stream('b')));
		p.complete(id('c'), Ok(stream('c')));
		p.mark_preload_failed(id('b'));
		assert_eq!(p.plan(&[id('b'), id('c')]).preload, None);
		// 先頭が替わると記録を捨てる。同じ曲が先頭に戻れば、もう一度準備を求める
		assert_eq!(p.plan(&[id('c')]).preload, Some(stream('c')));
		p.stash(stream('b'));
		assert_eq!(p.plan(&[id('b')]).preload, Some(stream('b')));
	}

	#[test]
	fn stale_preload_is_taken_only_when_head_changes() {
		let mut p = Prefetcher::new(2);
		p.mark_preloaded(id('b'), TrackId(7), started());
		assert_eq!(p.take_stale_preload(Some(&id('b'))), None);
		assert!(p.has_preloaded());
		assert_eq!(p.take_stale_preload(Some(&id('c'))), Some(TrackId(7)));
		assert!(!p.has_preloaded());
		assert_eq!(p.take_stale_preload(None), None);

		p.mark_preloaded(id('b'), TrackId(8), started());
		assert_eq!(p.take_stale_preload(None), Some(TrackId(8)));
	}

	#[test]
	fn early_resolve_is_tracked_once_and_not_planned() {
		let mut p = Prefetcher::new(2);
		assert!(p.begin_early(&id('a')));
		assert!(!p.begin_early(&id('a')), "同じ曲の先行の解決を重ねない");
		assert!(p.is_early(&id('a')));
		assert_eq!(
			p.plan(&[id('a'), id('b')]).resolve,
			Some(id('b')),
			"先行の解決の最中の曲は先読みで解決しない"
		);
		assert!(!p.take_early(&id('b')));
		assert!(p.take_early(&id('a')));
		assert!(!p.is_early(&id('a')));

		p.complete(id('c'), Ok(stream('c')));
		assert!(!p.begin_early(&id('c')), "解決済みの曲は解決しない");
		p.clear();
		assert!(!p.is_early(&id('a')));
	}
}

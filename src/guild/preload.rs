//! GuildActor の先読みと先行の解決。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 次の一手の判断は `prefetch.rs` が持ち、ここは解決と準備を実行する
//! - 呼び出し: `self.kick_prefetch().await`

use std::time::Duration;

use super::tasks::TaskKind;
use super::track::play_request;
use super::GuildActor;
use crate::db::queue;
use crate::domain::{Priority, ResolveError, ResolvedStream, TrackKey};
use crate::guild::message::GuildMessage;
use crate::guild::prefetch::StartedStream;
use crate::guild::state::PlayerState;

impl GuildActor {
	/// 先読みの解決結果を受け、先読みを進める。
	///
	/// - 前のセッションの結果なら捨てる (今のセッションの解決中の記録を消したり、失敗の記録を残したりしない)
	/// - 失敗した曲は再生するときに通常の優先度で解決し直す
	/// - 先行の解決 (`spawn_early_resolve`) の結果で、今の曲がその結果を待っていれば、今の曲の解決の結果として
	///   扱う (`on_resolved`。失敗もエラーコードごとの手順に乗る)。待っていなければ先読みの結果として預ける
	/// - 先行の解決が接続より先に成功したら、最初のチャンクを先に取り始める (`AudioBackend::warm_up`)
	///
	/// # 引数
	/// - `session`: 先読みを起動したときのセッションの番号
	/// - `key`: 解決した曲
	/// - `result`: 解決結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_prefetched(session, key, result).await;
	/// ```
	pub(super) async fn on_prefetched(
		&mut self,
		session: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	) {
		if !self.is_current_session(session) {
			tracing::debug!(
				guild = self.guild.get(),
				session,
				"前のセッションの先読みの結果を捨てます"
			);
			return;
		}
		let early = self.prefetch.take_early(&key);
		if early && self.waiting_for(&key) {
			if let Some(generation) = self.current.as_ref().map(|current| current.generation) {
				self.on_resolved(generation, key, result).await;
				return;
			}
		}
		// 接続より先に終わった先行の解決は、最初のチャンクを先に取り始める
		if let (true, None, Ok(stream)) = (early, self.voice.as_ref(), &result) {
			self.deps.audio.warm_up(stream);
		}
		if let Err(error) = &result {
			tracing::warn!(guild = self.guild.get(), key = %key.log_label(), %error, "先読みに失敗しました");
		}
		let succeeded = result.is_ok();
		self.prefetch.complete(key.clone(), result);
		if succeeded && self.waiting_for(&key) {
			// 今の曲が同じ曲の解決を待っていれば、その解決を待たずに先読みの結果で始める。
			// 遅れて届く今の曲の解決結果は、再生を始めた後なので捨てられる
			if let Some(stream) = self.prefetch.take_stream(&key) {
				self.play_resolved(stream).await;
				return;
			}
		}
		self.kick_prefetch().await;
	}

	/// 今の曲がこの曲の解決を待っているか (先読みの結果をそのまま使えるか)。
	///
	/// - 準備中で、取り直しの指定 (曲の失敗の後の同じ形式での取り直し) が無いときだけ true
	///
	/// # 引数
	/// - `key`: 先読みで解決した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.waiting_for(&key) { ... }
	/// ```
	fn waiting_for(&self, key: &TrackKey) -> bool {
		self.voice.is_some()
			&& self.current.as_ref().is_some_and(|current| {
				current.is_preparing() && !current.refresh && current.item.key == *key
			})
	}

	/// 先読みを進める。キューを変えた後にも呼ぶ。
	///
	/// - `preload` 済みの曲がキューの先頭 (次の曲) でなくなっていれば、バックエンドから捨てる。
	///   これは再生中でなくても行う
	/// - 再生中 (一時停止を含む) なら、キューの先頭から `playback.prefetch_tracks` 曲を読み、
	///   先頭が解決済みなら `preload` し、未解決の曲があれば 1 曲だけ解決を始める
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.kick_prefetch().await;
	/// ```
	pub(super) async fn kick_prefetch(&mut self) {
		if !self.prefetch_wanted() {
			return;
		}
		let guild = self.guild;
		let depth = self.prefetch.depth();
		let upcoming: Vec<TrackKey> = match self
			.deps
			.db
			.reader
			.read(move |c| queue::peek(c, guild, depth))
			.await
		{
			Ok(items) => items.into_iter().map(|q| q.item.key).collect(),
			Err(error) => {
				tracing::warn!(guild = guild.get(), %error, "先読みのためにキューを読めません");
				return;
			}
		};
		self.prefetch_upcoming(upcoming).await;
	}

	/// 先読みを見直す必要があるか (`kick_prefetch` の前提)。
	///
	/// # 戻り値
	/// 接続していて、再生中 (一時停止を含む) か準備済みの曲があれば true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !self.prefetch_wanted() { return; }
	/// ```
	fn prefetch_wanted(&self) -> bool {
		let playing = matches!(self.state, PlayerState::Playing | PlayerState::Paused);
		self.voice.is_some() && (playing || self.prefetch.has_preloaded())
	}

	/// 読み込み済みのキューの先頭で先読みを進める (`kick_prefetch` の読み取りの後半)。
	///
	/// - 前提 (`prefetch_wanted`) を満たさなければ何もしない
	///
	/// # 引数
	/// - `upcoming`: キューの先頭から `playback.prefetch_tracks` 曲の動画 (キューの順)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.prefetch_upcoming(upcoming).await;
	/// ```
	pub(super) async fn prefetch_upcoming(&mut self, mut upcoming: Vec<TrackKey>) {
		if !self.prefetch_wanted() {
			return;
		}
		self.append_looped_current(&mut upcoming).await;
		if let Some(track) = self.prefetch.take_stale_preload(upcoming.first()) {
			self.drop_preloaded(track).await;
		}
		if !matches!(self.state, PlayerState::Playing | PlayerState::Paused) {
			return;
		}
		let plan = self.prefetch.plan(&upcoming);
		if let Some(key) = plan.abandoned {
			self.abort_prefetch(&key);
		}
		if let Some(stream) = plan.preload {
			self.preload(stream).await;
		}
		if let Some(key) = plan.resolve {
			self.spawn_prefetch(key, Priority::Prefetch);
		}
	}

	/// ループ中でキューの曲が先読みの曲数に満たなければ、今の曲を先読みの並びの末尾に足す。
	///
	/// - 今の曲はキューから取り出してあり、終わるとキューの末尾へ戻ってから取り出される。足さないと、
	///   キューが空 (1 曲だけのループ) のときに次の周の曲を準備できず、毎周の継ぎ目で解決からやり直す
	/// - 今の曲がすでに並びにあれば足さない
	///
	/// # 引数
	/// - `upcoming`: キューの先頭からの曲 (キューの順)。足すときは末尾に足す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.append_looped_current(&mut upcoming).await;
	/// ```
	async fn append_looped_current(&mut self, upcoming: &mut Vec<TrackKey>) {
		let short = u32::try_from(upcoming.len()).unwrap_or(u32::MAX) < self.prefetch.depth();
		let Some(key) = self
			.current
			.as_ref()
			.map(|current| current.item.key.clone())
			.filter(|key| short && !upcoming.contains(key))
		else {
			return;
		};
		if self.settings().await.loop_limit().is_some() {
			upcoming.push(key);
		}
	}

	/// 先読みの解決を別タスクで始める。結果は今のセッションの番号を添えた `Prefetched` で届く。
	///
	/// - 結果は今のセッションの番号で照合する。退出やセッションの終わりの後の結果は捨てる
	///
	/// # 引数
	/// - `key`: 解決する曲
	/// - `priority`: 先読みは `Priority::Prefetch`、先行の解決は `Priority::Interactive`
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_prefetch(key, Priority::Prefetch);
	/// ```
	fn spawn_prefetch(&mut self, key: TrackKey, priority: Priority) {
		let resolver = self.deps.resolver.clone();
		let session = self.session;
		let kind = TaskKind::Prefetch {
			session,
			key: key.clone(),
		};
		self.spawn_task(kind, async move {
			let result = resolver.resolve(&key, priority).await;
			GuildMessage::Prefetched {
				session,
				key,
				result,
			}
		});
	}

	/// 接続を待つ間に、すぐ再生する曲の解決を別タスクで始める (先行の解決)。結果は `Prefetched` で届く。
	///
	/// - 優先度は `Priority::Interactive` (利用者が最初の音を待っているため)
	/// - 同じ曲の先行の解決の最中、解決済み、失敗した後なら始めない (`Prefetcher::begin_early`)
	/// - 結果は今のセッションの番号で照合する。退出やセッションの終わりの後の結果は捨てる
	///
	/// # 引数
	/// - `key`: すぐ再生する曲 (キューの先頭、または復元の曲)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_early_resolve(item.key.clone());
	/// ```
	pub(super) fn spawn_early_resolve(&mut self, key: TrackKey) {
		if !self.prefetch.begin_early(&key) {
			return;
		}
		tracing::debug!(guild = self.guild.get(), key = %key.log_label(), "接続を待つ間に解決を始めます");
		self.spawn_prefetch(key, Priority::Interactive);
	}

	/// 次の曲を `preload` で準備する。失敗したらその曲では繰り返さない。
	///
	/// - ライブ配信は準備しない (準備の失敗として扱う)。再生の直前に解決し直され、`play_stream` で飛ばす
	/// - PipeInput で再生する曲 (断片の目録を持たない https 以外の配信) は準備しない。準備の時点で yt-dlp を
	///   起動し、今の曲が終わるまでプロセスと接続を持ち続けるため。解決の結果は先読みの状態に残し、再生を始めるときに使う
	///
	/// # 引数
	/// - `stream`: 次の曲のストリーム
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.preload(stream).await;
	/// ```
	async fn preload(&mut self, stream: ResolvedStream) {
		let key = stream.key.clone();
		// ライブ配信と PipeInput の曲は準備しない (ライブ配信は play_stream で飛ばす)
		if stream.uses_pipe() {
			self.prefetch.mark_preload_failed(key);
			return;
		}
		let started = StartedStream::of(&stream);
		let volume = self.settings().await.volume;
		let request = play_request(stream, volume, Duration::ZERO, false, false);
		let limit = self.voice_limits().play();
		match self
			.call_voice_within(limit, move |voice| voice.preload(request))
			.await
		{
			Ok(track) => self.prefetch.mark_preloaded(key, track, started),
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "次の曲を準備できません");
				self.prefetch.mark_preload_failed(key);
			}
		}
	}
}

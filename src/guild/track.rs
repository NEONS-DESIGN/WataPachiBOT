//! GuildActor の曲の進行 (次の曲の取り出し、解決、再生の開始、終了の記録)。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 曲を飛ばしうる処理は `Next` を返し、呼び出し側が `advance_if` で次の曲へ進む
//! - 呼び出し: `self.start_next().await`

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use super::tasks::TaskKind;
use super::{GuildActor, Next, RetryWait};
use crate::audio::backend::{AudioError, PlayRequest, TrackId};
use crate::db::queue::{self, NewQueueItem};
use crate::db::{now_secs, DbError};
use crate::domain::{Priority, ResolveError, ResolvedStream, TrackKey, TrackKind};
use crate::guild::message::GuildMessage;
use crate::guild::notices::{keys, titled_code};
use crate::guild::prefetch::StartedStream;
use crate::guild::state::{CurrentTrack, PlayerState, SessionChannels};
use crate::guild::store;

/// 終えた曲の記録 (履歴、ループのときのキューの末尾への追加) に要る値。
struct FinishedRecord {
	/// 終えた曲
	item: NewQueueItem,
	/// 再生を始めた UNIX 秒。再生を始めていなければ None (履歴に記録しない)
	played_at: Option<i64>,
	/// ループ中ならキューの上限。ループしていなければ None
	loop_limit: Option<u32>,
}

impl GuildActor {
	/// 処理の結果が `Next::Advance` なら次の曲へ進む。`Next::Stay` なら何もしない。
	///
	/// - 曲を飛ばしうる処理 (`start_track`、`play_stream`、`skip_or_halt` など) の後は、必ずこれを通す
	///
	/// # 引数
	/// - `next`: 処理の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.start_track(item).await;
	/// self.advance_if(next).await;
	/// ```
	pub(super) async fn advance_if(&mut self, next: Next) {
		if next == Next::Advance {
			self.start_next().await;
		}
	}

	/// 解決できた今の曲の再生を始める。曲を飛ばしたら次の曲へ進む。
	///
	/// - 解決の失敗の数え方 (`attempts`) に成功を記録してから再生する
	///
	/// # 引数
	/// - `stream`: 今の曲の解決結果 (解決の結果、または先読みの結果)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.play_resolved(stream).await;
	/// ```
	pub(super) async fn play_resolved(&mut self, stream: ResolvedStream) {
		if let Some(current) = self.current.as_mut() {
			current.attempts.on_resolved();
		}
		let next = self.play_stream(stream).await;
		self.advance_if(next).await;
	}

	/// キューの先頭を次の曲にして再生を始める。
	///
	/// - 取り出しと `playback_state` の書き込みは 1 トランザクション
	/// - 取り出しに失敗したら、終わった曲の `playback_state` を消す (次の起動で再生し直さないため)。
	///   セッションでまだ曲を今の曲にしていなければ、行は前のセッションの曲なので消さない
	/// - 再生に失敗した曲は通知して飛ばし、次の曲へ進む
	/// - キューが空なら、問い合わせ待ちがあれば待ち、無ければ退出する
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.start_next().await;
	/// ```
	pub(super) async fn start_next(&mut self) {
		let Some(channels) = self.channels else {
			return;
		};
		let popped = self.pop_next(channels).await;
		self.start_popped(popped).await;
	}

	/// キューの先頭を取り出し、`playback_state` を書く (1 トランザクション。`store::pop_next`)。
	///
	/// - アクターを借りない future を返す (`write` が返すもの)
	/// - セッションでまだ曲を今の曲にしていなければ (新しいセッションの最初の取り出し)、残っている
	///   `playback_state` の曲を先にキューの先頭へ戻してから取り出す (`store::pop_session_first`)。
	///   前のセッションでキューへ戻す書き込みに失敗した曲を、上書きで失わないため
	///
	/// # 引数
	/// - `channels`: `playback_state` に書くセッションの宛先
	///
	/// # 戻り値
	/// 取り出した曲。キューが空なら None
	///
	/// # エラー
	/// 書き込みの失敗 (やり直しても失敗したとき)
	///
	/// # 呼び出し例
	/// ```ignore
	/// let popped = self.pop_next(channels).await;
	/// ```
	fn pop_next(
		&self,
		channels: SessionChannels,
	) -> impl Future<Output = Result<Option<NewQueueItem>, DbError>> + Send + 'static {
		let guild = self.guild;
		let first_of_session = !self.played_in_session;
		self.write(move |c| {
			if first_of_session {
				store::pop_session_first(c, guild, channels)
			} else {
				store::pop_next(c, guild, channels)
			}
		})
	}

	/// 終えた曲の記録に要る値を集める (ギルドの設定のループの上限を読む)。
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 戻り値
	/// 記録に要る値
	///
	/// # 呼び出し例
	/// ```ignore
	/// let record = self.finished_record(finished).await;
	/// ```
	async fn finished_record(&mut self, finished: CurrentTrack) -> FinishedRecord {
		let loop_limit = self.settings().await.loop_limit();
		FinishedRecord {
			item: finished.item,
			played_at: finished.started_at,
			loop_limit,
		}
	}

	/// 終えた曲 (終了、または `?skip` で飛ばした曲) を記録し、次の曲を始める。
	///
	/// - 記録と次の曲の取り出しは 1 回の書き込み (1 トランザクション) で行う (`store::finish_and_pop_next`)。
	///   ループ中は終えた曲をキューの末尾へ戻してから取り出す
	/// - 再生を始めていた曲だけを履歴に記録する。記録の失敗はログに残すだけで、取り出しは続ける
	/// - 取り出しに失敗したときの扱いは `start_next` と同じ
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.finish_and_start_next(finished).await;
	/// ```
	pub(super) async fn finish_and_start_next(&mut self, finished: CurrentTrack) {
		let Some(channels) = self.channels else {
			self.record_finished(finished).await;
			return;
		};
		let FinishedRecord {
			item,
			played_at,
			loop_limit,
		} = self.finished_record(finished).await;
		let guild = self.guild;
		let popped = self
			.write(move |c| {
				store::finish_and_pop_next(c, guild, &item, played_at, loop_limit, channels)
			})
			.await;
		self.start_popped(popped).await;
	}

	/// 取り出した曲で再生を始める。曲を飛ばしたら、次の曲を取り出して繰り返す。
	///
	/// - 取り出しに失敗したら、終わった曲の `playback_state` を消す (次の起動で再生し直さないため)。
	///   セッションでまだ曲を今の曲にしていなければ、行は前のセッションの曲なので消さない
	/// - キューが空なら、問い合わせ待ちがあれば待ち、無ければ退出する
	///
	/// # 引数
	/// - `popped`: 取り出しの結果 (`store::pop_next` などの戻り値)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.start_popped(popped).await;
	/// ```
	async fn start_popped(&mut self, mut popped: Result<Option<NewQueueItem>, DbError>) {
		loop {
			let item = match popped {
				Ok(Some(item)) => item,
				Ok(None) => {
					self.wait_or_leave(true).await;
					return;
				}
				Err(error) => {
					tracing::error!(guild = self.guild.get(), %error, "次の曲を取り出せません");
					// 曲を今の曲にする前の行は前のセッションの曲 (戻せなかった曲) のため消さない
					if self.played_in_session {
						self.discard_saved_state().await;
					}
					self.wait_or_leave(false).await;
					return;
				}
			};
			if self.start_track(item).await == Next::Stay {
				return;
			}
			let Some(channels) = self.channels else {
				return;
			};
			popped = self.pop_next(channels).await;
		}
	}

	/// 曲を今の曲にして再生を始める。世代を 1 つ進める。
	///
	/// - 準備済み (`preload`) の曲、解決済みの曲の順に使う。どちらも無ければ解決を別タスクで始める。
	///   接続を待つ間に始めた解決 (`spawn_early_resolve`) の最中なら、解決を重ねずにその結果を待つ
	/// - 準備済みの曲を始められなければ、バックエンドから捨ててから解決済みのストリームで作り直す
	/// - `playback_state` は呼び出し側が書いておく
	///
	/// # 引数
	/// - `item`: 今の曲にする曲
	///
	/// # 戻り値
	/// 再生を始めた、または解決を始めたら `Next::Stay`。再生に失敗して曲を飛ばしたら `Next::Advance`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.start_track(item).await; self.advance_if(next).await;
	/// ```
	pub(super) async fn start_track(&mut self, item: NewQueueItem) -> Next {
		let key = item.key.clone();
		self.set_current(Some(item));
		self.state = PlayerState::Preparing;
		if let Some((track, started)) = self.prefetch.take_preloaded(&key) {
			if self.start_preloaded(track, started).await {
				return Next::Stay;
			}
			self.drop_preloaded(track).await;
		}
		if let Some(stream) = self.take_stream_or_resolve(key) {
			return self.play_stream(stream).await;
		}
		if self.slow.is_none() {
			self.slow = Some(Instant::now() + self.slow_threshold());
		}
		Next::Stay
	}

	/// 今の曲の解決結果を用意する。預けた結果 (先読み・`?p` の解決) があれば返し、無ければ解決を始めて None を返す。
	///
	/// - 接続を待つ間に始めた解決 (`spawn_early_resolve`) の最中なら、重ねて解決せずにその結果を待つ (`on_prefetched`)
	/// - 今の曲に取り直しの指定がある、または PipeInput で流す (曲の失敗の後) ときは、預けた結果を使わずに解決する
	///   (`spawn_resolve` が取り直しと目録の要否を決めるため)
	/// - 曲の開始、起動時の復元、回復の再接続の後に使う
	///
	/// # 引数
	/// - `key`: 今の曲
	///
	/// # 戻り値
	/// 預けた解決結果。解決を始めた、または先行の解決を待つなら None (結果は後でメッセージで届く)
	///
	/// # 呼び出し例
	/// ```ignore
	/// if let Some(stream) = self.take_stream_or_resolve(key) { self.play_resolved(stream).await; }
	/// ```
	pub(super) fn take_stream_or_resolve(&mut self, key: TrackKey) -> Option<ResolvedStream> {
		let fresh_only = self
			.current
			.as_ref()
			.is_some_and(|current| current.refresh || current.use_pipe);
		if !fresh_only {
			if let Some(stream) = self.prefetch.take_stream(&key) {
				return Some(stream);
			}
		}
		if !self.prefetch.is_early(&key) {
			self.spawn_resolve(key);
		}
		None
	}

	/// 準備済みの曲の再生を始める。
	///
	/// # 引数
	/// - `track`: `preload` で得た識別子
	/// - `started`: 準備したときの解決で分かった形式・画像の URL・長さ
	///
	/// # 戻り値
	/// 始めたら true。失敗したら false (呼び出し側は解決済みのストリームで作り直す)
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.start_preloaded(track, started).await { return; }
	/// ```
	async fn start_preloaded(&mut self, track: TrackId, started: StartedStream) -> bool {
		match self.call_voice(|voice| voice.start_preloaded(track)).await {
			Ok(()) => {
				self.on_started(track, started, false).await;
				true
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "準備済みの曲を始められません。作り直します");
				false
			}
		}
	}

	/// 解決済みのストリームで今の曲を再生する。
	///
	/// - 位置と方式は今の曲の `start_at` と `use_pipe` に従う (失敗や回復の後の再開)
	/// - 時間切れなら曲は飛ばさない。セッションが壊れたとみなし、回復の後に再生し直す
	/// - 失敗は曲に固有でない飛ばしとして数え、続いていれば飛ばさずに再生を止める (`skip_or_halt`)
	/// - ライブ配信は再生せず、曲に固有の飛ばしとして `error.live_skipped` を通知する
	///
	/// # 引数
	/// - `stream`: 今の曲のストリーム
	///
	/// # 戻り値
	/// 始めた、回復を待つ、または再生を止めたなら `Next::Stay`。失敗して曲を飛ばしたら (通知済み) `Next::Advance`
	///
	/// # 呼び出し例
	/// ```ignore
	/// let next = self.play_stream(stream).await; self.advance_if(next).await;
	/// ```
	async fn play_stream(&mut self, stream: ResolvedStream) -> Next {
		// 検索やプレイリストで入った曲は、解決して初めてライブ配信と分かる。曲に固有の理由として飛ばす
		if stream.is_live {
			tracing::info!(guild = self.guild.get(), key = %stream.key.log_label(), "ライブ配信のため飛ばします");
			return self.skip_or_halt(keys::LIVE_SKIPPED, true).await;
		}
		let volume = self.settings().await.volume;
		let (start_at, force_pipe, paused) = self
			.current
			.as_ref()
			.map(|current| (current.start_at, current.use_pipe, current.pause_on_start))
			.unwrap_or_default();
		let started = StartedStream::of(&stream);
		// 一時停止に戻す曲は、一時停止のまま載せる (始めてから止めると一瞬音が出るため)
		let request = play_request(stream, volume, start_at, force_pipe, paused);
		let limit = self.voice_limits().play();
		match self
			.call_voice_within(limit, move |voice| voice.play(request))
			.await
		{
			Ok(track) => {
				self.on_started(track, started, paused).await;
				Next::Stay
			}
			Err(AudioError::Timeout) => {
				tracing::warn!(
					guild = self.guild.get(),
					"再生の開始が時間切れになりました。回復の後に再生し直します"
				);
				Next::Stay
			}
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "曲を再生できません");
				self.skip_or_halt(keys::TRACK_SKIPPED, false).await
			}
		}
	}

	/// 再生の開始を記録し、通知して先読みを進める。
	///
	/// - 再生中の通知は曲ごとに 1 回。失敗や回復の後の再開では通知しない。復元の曲は復元のカード (再開箇所付き) を送る
	/// - 最初の再生では、カードの待機数と先読みの対象をキューから 1 回で読む (復元の曲も同じ)
	/// - 一時停止に戻す予定 (`pause_on_start`) のある曲は一時停止のまま載せてある (`play_stream`) ため、
	///   音声は呼ばずに Paused として記録する (通知の前に)。
	///   準備済みの曲 (`start_preloaded`) は、キューから取り出したばかりで予定を持たないため一時停止にならない
	/// - 作り直した曲 (2 回目以降の再生) は、始めた位置と一時停止の状態をすぐ保存する
	///   (`?rejoin` の前に一時停止中として保存した状態を、再開した状態に直すため)
	/// - 取得の不調による飛ばしの連続 (`skip_streak`) は数え直さない (取得の不調では始まった直後に失敗するため。
	///   曲が流れた時間、曲の終わり、利用者の操作で数え直す)
	/// - 長さの分からない (None か 0 の) 曲 (Bandcamp のアルバムの曲など) は、解決で分かった長さを当てる
	/// - SoundCloud の曲は、題名をいつも解決で分かった題名に替える (プレイリストの要素の仮の題名を直すため)。
	///   解決の題名が空なら替えない。YouTube と Bandcamp の曲の題名は替えない
	/// - 替えた長さと題名は今の曲 (`current.item`) に持つため、再生中の通知とカード、`?np`、履歴に出る。
	///   今の曲をキューへ戻すとき (ループで末尾へ戻す、`?pn` などで先頭へ戻す) も、替えた値で戻す (意図した動き)。
	///   ほかのキューの行と、すでに書いた `playback_state` の行は書き換えない
	///
	/// # 引数
	/// - `track`: 再生を始めた曲の識別子
	/// - `started`: 解決で分かった形式 (曲の失敗の後の取り直しで同じ形式に固定する)・画像の URL・長さ・題名・
	///   曲のページの URL
	/// - `loaded_paused`: 一時停止のまま載せたか (`PlayRequest::paused`。今の曲の `pause_on_start` と同じ)
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_started(track, StartedStream::of(&stream), false).await;
	/// ```
	async fn on_started(&mut self, track: TrackId, started: StartedStream, loaded_paused: bool) {
		let Some(current) = self.current.as_mut() else {
			return;
		};
		let StartedStream {
			format_id,
			thumbnail,
			duration_s,
			title,
			webpage_url,
		} = started;
		let first_start = current.started_at.is_none();
		current.mark_started(track, now_secs());
		current.format_id = Some(format_id);
		// 0 も不明として扱う (表示の `format_duration` と同じ)
		if current.item.duration_s.filter(|secs| *secs > 0).is_none() {
			current.item.duration_s = duration_s;
		}
		if current.item.key.kind() == TrackKind::SoundCloud && !title.is_empty() {
			current.item.title = title;
		}
		let start_at = current.start_at;
		let resume_at = current.restored.then_some(start_at);
		self.state = PlayerState::Playing;
		self.slow = None;
		// 健全性の猶予は、この曲の開始 (`TrackStarted`) が届いてから数える
		self.sup.started_at = None;
		if loaded_paused {
			self.mark_paused_after_restart();
		}
		self.log_startup();
		if first_start {
			let Some(item) = self.current.as_ref().map(|current| current.item.clone()) else {
				return;
			};
			// カード (再生中・復元) の待機数と先読みの対象を、1 回の読み取りでまとめて読む
			match self.read_queue_head().await {
				Ok((waiting, upcoming)) => {
					self.announce_start(&item, waiting, thumbnail, webpage_url, resume_at);
					self.prefetch_upcoming(upcoming).await;
				}
				Err(error) => {
					tracing::warn!(guild = self.guild.get(), %error, "キューを読めません。待機数を 0 として扱い、先読みしません");
					self.announce_start(&item, 0, thumbnail, webpage_url, resume_at);
				}
			}
			return;
		}
		let paused = self.persisted_paused();
		self.persist_position(start_at, paused).await;
		self.kick_prefetch().await;
	}

	/// セッションの最初の曲の再生を頼んだときに、セッションの始めからの時間を INFO に 1 行残す。
	///
	/// - 記録はセッションごとに 1 回だけ出し、出したら捨てる (曲の作り直しや次の曲では出さない)
	/// - 時間は再生を頼んだ時点まで。入力の最初の取得と送信の始まりは含まない。
	///   曲の開始を受けた時点までの時間は `on_track_started` が別に出す
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.log_startup();
	/// ```
	fn log_startup(&mut self) {
		let Some(startup) = self.startup.take() else {
			return;
		};
		self.first_audio_from = Some(startup.opened);
		tracing::info!(
			guild = self.guild.get(),
			elapsed_ms = startup.opened.elapsed().as_millis() as u64,
			connect_ms = startup
				.connected
				.map(|connected| connected.as_millis() as u64),
			"セッションの最初の曲の再生を頼みました"
		);
	}

	/// キューの曲数と、先頭から `playback.prefetch_tracks` 曲の動画を DbReader から 1 回で読む。
	///
	/// # 戻り値
	/// キューの曲数と、先頭からの動画 (キューの順)
	///
	/// # エラー
	/// 読み取りの失敗
	///
	/// # 呼び出し例
	/// ```ignore
	/// let (waiting, upcoming) = self.read_queue_head().await?;
	/// ```
	async fn read_queue_head(&mut self) -> Result<(u32, Vec<TrackKey>), DbError> {
		let guild = self.guild;
		let depth = self.prefetch.depth();
		self.deps
			.db
			.reader
			.read(move |c| {
				let count = queue::count(c, guild)?;
				let upcoming = queue::peek(c, guild, depth)?
					.into_iter()
					.map(|q| q.item.key)
					.collect();
				Ok((count, upcoming))
			})
			.await
	}

	/// 今の曲から外した曲を、飛ばしたこととして曲名を添えて通知し、今の曲を空にする。
	///
	/// - 取得の不調による飛ばしの連続を数える場面では `skip_or_halt` を使う
	/// - 外した曲の記録 (履歴、ループ) は呼び出し側が決める
	///
	/// # 引数
	/// - `key`: 通知のキー (理由ごとの文面。曲名を差し込む)
	/// - `skipped`: 今の曲から外した曲 (`self.current.take()` の値)。None なら通知しない
	///
	/// # 呼び出し例
	/// ```ignore
	/// let skipped = self.current.take();
	/// self.skip_current(keys::TRACK_SKIPPED, skipped.as_ref());
	/// ```
	pub(super) fn skip_current(&mut self, key: &'static str, skipped: Option<&CurrentTrack>) {
		if let (Some(current), Some(channels)) = (skipped, self.channels) {
			self.notify_outcome(channels.text, titled_code(key, &current.item.title));
		}
		self.set_current(None);
	}

	/// 今の曲の解決を別タスクで始める。結果は今の世代を添えた `Resolved` で届く。
	///
	/// - 今の曲に取り直しの指定 (曲の失敗の後) があれば、キャッシュを使わずに同じ形式で取り直す
	/// - PipeInput で流す SoundCloud とニコニコ動画の曲は、取り直しの指定の有無によらず、断片の目録を作らずに
	///   取り直す (`refresh_without_index`)。PipeInput は目録を使わないため、断片の取得と待ちを省き、目録の失敗で
	///   飛ばされないようにする (回復の再接続のように、取り直しの指定が下りた後の解決も含む)。
	///   どちらも HLS の解決結果はキャッシュに書かないため、ワーカーへの問い合わせは 1 回のまま
	///
	/// # 引数
	/// - `key`: 今の曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_resolve(key);
	/// ```
	pub(super) fn spawn_resolve(&mut self, key: TrackKey) {
		let generation = self.generation;
		let resolver = self.deps.resolver.clone();
		let plan = self
			.current
			.as_ref()
			.filter(|current| current.item.key == key)
			.map(|current| {
				let without_index = current.use_pipe && key.kind().builds_hls_index();
				(current.refresh, without_index, current.format_id.clone())
			});
		let kind = TaskKind::Resolve {
			generation,
			key: key.clone(),
		};
		self.spawn_task(kind, async move {
			let result = match plan {
				Some((_, true, format_id)) => {
					resolver
						.refresh_without_index(&key, format_id.as_deref())
						.await
				}
				Some((true, false, format_id)) => {
					resolver.refresh(&key, format_id.as_deref()).await
				}
				_ => resolver.resolve(&key, Priority::Interactive).await,
			};
			GuildMessage::Resolved {
				generation,
				key,
				result,
			}
		});
	}

	/// 今の曲の解決結果を受ける。
	///
	/// - 世代が違う、曲が違う、または再生を始めた後なら捨てる (古い結果で再生を始めない)
	/// - 失敗ならエラーコードごとに、やり直すか飛ばすかを決める (`on_resolve_failed`)
	/// - 飛ばした、または再生に失敗したら次の曲へ進む
	///
	/// # 引数
	/// - `generation`: 解決を始めたときの世代
	/// - `key`: 解決した曲
	/// - `result`: 解決結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_resolved(generation, key, result).await;
	/// ```
	pub(super) async fn on_resolved(
		&mut self,
		generation: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	) {
		let fresh = self.current.as_ref().is_some_and(|current| {
			current.generation == generation && current.is_preparing() && current.item.key == key
		});
		if !fresh {
			tracing::debug!(
				guild = self.guild.get(),
				generation,
				"古い解決結果を捨てます"
			);
			return;
		}
		match result {
			Ok(stream) => self.play_resolved(stream).await,
			Err(error) => {
				let next = self.on_resolve_failed(&error).await;
				self.advance_if(next).await;
			}
		}
	}

	/// 再生の開始のイベントを受ける。
	///
	/// - 状態は `play` の成功で変えているため、状態は変えない
	/// - 今の曲なら、健全性の猶予の起点をこの時刻にする (それまでは判定しない)
	/// - セッションの最初の曲なら、セッションの始めからの時間を INFO に 1 回だけ残す (入力の準備と解析を含む)
	/// - 今の曲でなければログに残すだけ
	///
	/// # 引数
	/// - `track`: 始まった曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_track_started(track);
	/// ```
	pub(super) fn on_track_started(&mut self, track: TrackId) {
		let is_current = self
			.current
			.as_ref()
			.is_some_and(|current| current.track == Some(track));
		tracing::debug!(
			guild = self.guild.get(),
			track = track.0,
			is_current,
			"曲が始まりました"
		);
		if is_current {
			self.sup.started_at = Some(Instant::now());
			self.sup.judge.reset();
			if let Some(opened) = self.first_audio_from.take() {
				tracing::info!(
					guild = self.guild.get(),
					elapsed_ms = opened.elapsed().as_millis() as u64,
					"セッションの最初の曲の開始を受けました"
				);
			}
		}
	}

	/// 曲の終了を受ける。
	///
	/// - 今の曲でなければ無視する
	/// - 曲が最後まで流れたため、取得の不調による飛ばしの連続 (`skip_streak`) を数え直す
	/// - 履歴に記録し、ループ中ならキューの末尾へ戻してから、次の曲を始める (`finish_and_start_next`)
	///
	/// # 引数
	/// - `track`: 終わった曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_track_ended(track).await;
	/// ```
	pub(super) async fn on_track_ended(&mut self, track: TrackId) {
		let Some(finished) = self.current.take_if(|current| current.track == Some(track)) else {
			tracing::debug!(
				guild = self.guild.get(),
				track = track.0,
				"今の曲ではない終了を無視します"
			);
			return;
		};
		self.sup.skip_streak = 0;
		self.set_current(None);
		self.finish_and_start_next(finished).await;
	}

	/// 終えた曲を記録するだけで、次の曲は取り出さない (セッションの宛先が無いとき、曲に固有でない理由で飛ばしたとき)。
	///
	/// - 再生を始めていた曲だけを履歴に記録する
	/// - ループ中ならキューの末尾へ戻す (飛ばした曲も戻す)
	/// - 書き込みに失敗したらログに残すだけ
	///
	/// # 引数
	/// - `finished`: 今の曲から外した曲
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.record_finished(finished).await;
	/// ```
	pub(super) async fn record_finished(&mut self, finished: CurrentTrack) {
		let FinishedRecord {
			item,
			played_at,
			loop_limit,
		} = self.finished_record(finished).await;
		let guild = self.guild;
		if let Err(error) = self
			.write(move |c| store::finish(c, guild, &item, played_at, loop_limit))
			.await
		{
			tracing::error!(guild = guild.get(), %error, "終わった曲を記録できません");
		}
	}

	/// 準備済みの曲をバックエンドから捨てる。失敗とタイムアウトはログに残すだけ。
	///
	/// # 引数
	/// - `track`: `preload` で得た識別子
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.drop_preloaded(track).await;
	/// ```
	pub(super) async fn drop_preloaded(&mut self, track: TrackId) {
		if self.voice.is_none() {
			return;
		}
		if let Err(error) = self.call_voice(|voice| voice.drop_preloaded(track)).await {
			tracing::warn!(guild = self.guild.get(), %error, "準備済みの曲を捨てられません");
		}
	}

	/// 今の曲の再生を止める (準備済みの曲は残る)。失敗とタイムアウトはログに残すだけ。
	///
	/// - 止めた曲の終了のイベントが後で届いても、今の曲を差し替えてあれば無視される
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.stop_playback().await;
	/// ```
	pub(super) async fn stop_playback(&mut self) {
		if self.voice.is_none() {
			return;
		}
		if let Err(error) = self.call_voice(|voice| voice.stop()).await {
			tracing::warn!(guild = self.guild.get(), %error, "再生を止められません");
		}
	}

	/// 今の曲を差し替え、世代を 1 つ進める。
	///
	/// # 引数
	/// - `item`: 次の曲。None なら今の曲を無しにする
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.set_current(Some(item));
	/// ```
	pub(super) fn set_current(&mut self, item: Option<NewQueueItem>) {
		// 前の曲の解決のやり直しの待ちは捨てる
		let generation = self.advance_generation(RetryWait::Discard);
		self.abort_stale_resolves(item.as_ref().map(|item| &item.key));
		self.played_in_session |= item.is_some();
		self.current = item.map(|item| CurrentTrack::new(item, generation));
	}

	/// 曲の世代を 1 つ進める。世代を進める処理はすべてここを通す。
	///
	/// - 古い世代の解決結果、前の再生の終了・失敗のイベントは、以後の照合で捨てられる
	/// - `rate_limited` の解決のやり直しの待ち (`retry_at`) は `retry` に従って捨てるか、新しい世代へ移す
	/// - 今の曲の世代は呼び出し側が書き換える (`CurrentTrack::new` か `CurrentTrack::restart`)
	///
	/// # 引数
	/// - `retry`: 解決のやり直しの待ちの扱い
	///
	/// # 戻り値
	/// 新しい世代
	///
	/// # 呼び出し例
	/// ```ignore
	/// let generation = self.advance_generation(RetryWait::Discard);
	/// ```
	pub(super) fn advance_generation(&mut self, retry: RetryWait) -> u64 {
		self.generation += 1;
		let generation = self.generation;
		self.sup.retry_at = match retry {
			RetryWait::Discard => None,
			RetryWait::Carry => self.sup.retry_at.map(|(at, _)| (at, generation)),
		};
		generation
	}
}

/// 再生の要求を作る。ライブ配信と https 以外の配信、`force_pipe` の指定は PipeInput で再生する。
///
/// # 引数
/// - `stream`: 解決済みのストリーム
/// - `volume`: 音量 (1.0 が等倍)
/// - `start_at`: 再生を始める位置
/// - `force_pipe`: 配信の種類によらず PipeInput で再生するか (曲の失敗の 2 回目)
/// - `paused`: 一時停止のまま載せるか (一時停止中の曲の作り直し、一時停止の状態での復元)
///
/// # 戻り値
/// 再生の要求
///
/// # 呼び出し例
/// ```ignore
/// voice.play(play_request(stream, settings.volume, Duration::ZERO, false, false)).await?;
/// ```
pub(super) fn play_request(
	stream: ResolvedStream,
	volume: f32,
	start_at: Duration,
	force_pipe: bool,
	paused: bool,
) -> PlayRequest {
	let use_pipe = force_pipe || stream.uses_pipe();
	PlayRequest {
		key: stream.key.clone(),
		stream: Some(stream),
		start_at,
		volume,
		use_pipe,
		paused,
	}
}

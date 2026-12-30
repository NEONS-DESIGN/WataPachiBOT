//! GuildActor の再生のセッション (接続、流し終えた後の待ち、退出)。
//! - `actor.rs` の子のモジュール。アクターの状態を直接扱う
//! - 接続は別タスクで行い、結果を `Connected` で受け取る。セッションの番号で古い結果を見分ける
//! - 呼び出し: `self.begin_session_if_needed(voice, text).await`、`self.leave().await`

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::operate;
use super::tasks::TaskKind;
use super::{GuildActor, StartupTiming};
use crate::audio::backend::{AudioError, VoiceSession};
use crate::db::playback;
use crate::db::DbError;
use crate::domain::{ChannelId, GuildId};
use crate::guild::message::{GuildMessage, VoiceLink};
use crate::guild::notices::{denial_notice, keys, plain};
use crate::guild::state::{PlayerState, SessionChannels};
use crate::guild::store;
use crate::guild::voice_call::{
	check_access, disconnect_within, with_timeout, AccessPurpose, VoiceCall,
};

impl GuildActor {
	/// Idle なら、準備中を通知して再生のセッションを始める (`begin_session`)。
	///
	/// - キューを流し終えて待っている (`linger`) なら、待ちを終える。実行者が同じボイスチャンネルに居れば
	///   接続をそのまま使い (`resume_from_linger`)、別のチャンネルなら知らせずに新しいセッションを始める
	///   (前の接続の切断は、新しい接続のタスクが先に行う)
	/// - それ以外 (接続中・準備中・再生中など) は何もしない
	///
	/// # 引数
	/// - `voice`: 実行者のボイスチャンネル
	/// - `text`: 通知先のテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.begin_session_if_needed(voice, context.text_channel).await;
	/// ```
	pub(super) async fn begin_session_if_needed(&mut self, voice: ChannelId, text: ChannelId) {
		if self.linger.is_some() {
			if self
				.channels
				.is_some_and(|channels| channels.voice == voice)
			{
				self.resume_from_linger(text);
				return;
			}
			tracing::info!(
				guild = self.guild.get(),
				"待ちの間に別のボイスチャンネルから ?p されたため、退出して入り直します"
			);
			// 切断は接続のタスクが先に行う (問い合わせを切断の分だけ遅らせないため)
			let previous = self.voice.take();
			self.reset_to_idle();
			self.begin_session(SessionChannels { voice, text }, previous);
			return;
		}
		if self.state == PlayerState::Idle {
			self.begin_session(SessionChannels { voice, text }, None);
		}
	}

	/// キューを流し終えた後の待ちを終え、同じ接続のまま新しい曲の準備に戻る。
	///
	/// - 準備中を通知し、通知先を `text` にする (`playback_state` は次の曲の取り出しで書く)
	/// - セッションで曲を今の曲にしたかの印を下ろす (この後の問い合わせが失敗しても再生の終了を重ねて知らせないため)
	/// - 開始までの時間の記録を始め直す (接続の時間は 0 として記録する)
	///
	/// # 引数
	/// - `text`: `?p` を受けたテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.resume_from_linger(context.text_channel);
	/// ```
	fn resume_from_linger(&mut self, text: ChannelId) {
		self.linger = None;
		self.notify(text, plain(keys::PREPARING));
		if let Some(channels) = self.channels.as_mut() {
			channels.text = text;
		}
		self.played_in_session = false;
		let now = Instant::now();
		self.slow = Some(now + self.slow_threshold());
		self.startup = Some(StartupTiming {
			opened: now,
			connected: Some(Duration::ZERO),
		});
	}

	/// キューを流し終えた後の待ちの時刻になった。知らせずに退出する (キューは空)。
	///
	/// # 呼び出し例
	/// ```ignore
	/// () = wait_deadline(linger) => self.on_linger_timeout().await,
	/// ```
	pub(super) async fn on_linger_timeout(&mut self) {
		self.linger = None;
		tracing::debug!(guild = self.guild.get(), "待ちの時間を過ぎたため退出します");
		self.leave().await;
	}

	/// キューを流し終えた後の待ちの最中なら、知らせずに退出する。
	///
	/// - 聞き手が居なくなったとき、接続が切れたときに使う (待ちは次の `?p` のためなので、続ける意味が無い)
	///
	/// # 戻り値
	/// 待ちの最中で退出したら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if self.leave_if_lingering().await { return; }
	/// ```
	pub(super) async fn leave_if_lingering(&mut self) -> bool {
		if self.linger.is_none() {
			return false;
		}
		self.on_linger_timeout().await;
		true
	}

	/// `?p` を受けたテキストチャンネルを、セッションの通知先にする (自動退出などを最後の `?p` の場所へ知らせる)。
	///
	/// - 再生中・一時停止中・回復中のときだけ替える。接続中と準備中は替えない
	///   (準備中のメッセージは準備の結果の通知が同じチャンネルで置き換えるため、替えると前のチャンネルに残る)
	/// - 通知先が同じなら何もしない
	/// - `playback_state` の通知先も書き換える (今のセッションの行の見分けと、再起動の後の復元の通知に使うため)。
	///   書けなければログに残す
	///
	/// # 引数
	/// - `text`: `?p` を受けたテキストチャンネル
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.follow_text_channel(context.text_channel).await;
	/// ```
	pub(super) async fn follow_text_channel(&mut self, text: ChannelId) {
		if !matches!(
			self.state,
			PlayerState::Playing | PlayerState::Paused | PlayerState::Recovering
		) {
			return;
		}
		let Some(channels) = self.channels.as_mut() else {
			return;
		};
		if channels.text == text {
			return;
		}
		channels.text = text;
		let guild = self.guild;
		if let Err(error) = self
			.write(move |c| playback::set_text_channel(c, guild, text))
			.await
		{
			tracing::error!(guild = guild.get(), %error, "通知先を再生状態に保存できません");
		}
	}

	/// 再生のセッションを始める。準備中を通知し、接続を別タスクで始める。
	///
	/// - セッションの番号を 1 つ進める。以後、前のセッションで起動した処理の結果は捨てる
	/// - 接続は `VoiceLimits::connect` で打ち切る。結果は `Connected` で届く
	///
	/// # 引数
	/// - `channels`: 接続するボイスチャンネルと、通知先のテキストチャンネル
	/// - `previous`: 接続の前に切断するセッション。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.begin_session(SessionChannels { voice, text }, None);
	/// ```
	pub(super) fn begin_session(
		&mut self,
		channels: SessionChannels,
		previous: Option<Box<dyn VoiceSession>>,
	) {
		self.notify(channels.text, plain(keys::PREPARING));
		self.open_session(channels, previous);
	}

	/// セッションを始め、接続を別タスクで始める。通知はしない (`?p` と復元の共通の部分)。
	///
	/// - Connecting にし、セッションの番号を 1 つ進め、準備の遅延の通知の時刻を決める
	///
	/// # 引数
	/// - `channels`: 接続するボイスチャンネルと、通知先のテキストチャンネル
	/// - `previous`: 接続の前に切断するセッション。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.open_session(SessionChannels { voice, text }, None);
	/// ```
	pub(super) fn open_session(
		&mut self,
		channels: SessionChannels,
		previous: Option<Box<dyn VoiceSession>>,
	) {
		self.state = PlayerState::Connecting;
		self.channels = Some(channels);
		// Idle の間のコマンド (?loop、?vol) で読んだ設定を持ち越さず、セッションの始めに読み直す
		self.settings = None;
		let now = Instant::now();
		self.slow = Some(now + self.slow_threshold());
		self.startup = Some(StartupTiming {
			opened: now,
			connected: None,
		});
		self.session += 1;
		self.spawn_connect(channels.voice, previous);
	}

	/// ボイスチャンネルへの接続を別タスクで始める。結果は今のセッションの番号を添えた `Connected` で届く。
	///
	/// - 接続は `VoiceLimits::connect` で打ち切る (バックエンドの参加の時間切れと Call の削除が先に終わる長さ)
	/// - `previous` があれば、同じタスクの中で先に切断してから接続する (切断と接続の順を保ち、アクターは待たない)。
	///   切断は `VoiceLimits::disconnect` で打ち切り、失敗はログに残すだけ
	/// - 参加を始める前に取り消しの印 (`connect_cancel`) が立っていたら接続せず、
	///   `AudioError::NotConnected` を返す (`on_connected` が古い結果として捨てる)
	/// - 権限と満員の確認 (`check_access`。REST を待つことがある) と参加を同時に始める (確認の REST の分だけ
	///   参加を遅らせないため)。確認が断ったら `AudioError::Denied` を返し、参加の結果は使わずに切断する
	///   (参加が先に終わっていればその場で、まだなら終わるのを別タスクで待って)。
	///   参加が先に終わっても確認の結果を待つ (話す権限が無いのに入ったままにしないため)
	/// - 確認の最中の `?leave` では参加は止めない。届いた接続は `on_connected` が古いものとして切断する
	/// - セッションの始めと、回復の再接続で使う (回復ではセッションの番号を変えない)
	///
	/// # 引数
	/// - `channel`: 接続するボイスチャンネル
	/// - `previous`: 接続の前に切断するセッション (回復の再接続、待ちの間の別のチャンネルからの `?p`)。無ければ None
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.spawn_connect(channels.voice, None);
	/// ```
	pub(super) fn spawn_connect(
		&mut self,
		channel: ChannelId,
		previous: Option<Box<dyn VoiceSession>>,
	) {
		let session = self.session;
		let audio = self.deps.audio.clone();
		let access = self.deps.access.clone();
		let guild = self.guild;
		let events = self.tx.clone();
		let limit = self.voice_limits().connect();
		let access_limit = self.voice_limits().access();
		let disconnect_limit = self.voice_limits().disconnect();
		let cancel = Arc::new(AtomicBool::new(false));
		self.connect_cancel = Arc::clone(&cancel);
		self.spawn_task(TaskKind::Connect(session), async move {
			let cancelled = || GuildMessage::Connected {
				session,
				result: Err(AudioError::NotConnected),
			};
			if let Some(previous) = previous {
				disconnect_within(guild, disconnect_limit, previous).await;
			}
			if cancel.load(Ordering::Acquire) {
				return cancelled();
			}
			// 参加は別タスクへ渡すことがあるため、Box に入れて持つ
			let mut joining: VoiceCall<'static, Box<dyn VoiceSession>> = Box::pin(async move {
				with_timeout(limit, audio.connect(guild, channel, events)).await
			});
			let checking = check_access(
				access.as_ref(),
				access_limit,
				guild,
				channel,
				AccessPurpose::Join,
			);
			tokio::pin!(checking);
			let (denial, joined) = tokio::select! {
				denial = &mut checking => (denial, None),
				joined = &mut joining => (checking.await, Some(joined)),
			};
			let result = match (denial, joined) {
				(Some(denial), joined) => {
					abandon_join(guild, disconnect_limit, joined, joining);
					Err(AudioError::Denied(denial))
				}
				(None, Some(joined)) => joined,
				(None, None) => joining.await,
			};
			GuildMessage::Connected {
				session,
				result: result.map(VoiceLink),
			}
		});
	}

	/// 結果が今のセッションのものか。
	///
	/// - 番号が違う、または Idle (同じ番号のセッションが終わった後) なら古い
	///
	/// # 引数
	/// - `session`: 結果を起動したときのセッションの番号
	///
	/// # 戻り値
	/// 今のセッションの結果なら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if !self.is_current_session(session) { return; }
	/// ```
	pub(super) fn is_current_session(&self, session: u64) -> bool {
		session == self.session && self.state != PlayerState::Idle
	}

	/// 接続の完了を受ける。
	///
	/// - 古い接続 (セッションの番号が違う、または Connecting / Recovering でない) なら、別タスクで切断して捨てる
	///   (アクターは切断を待たない。バックエンドは Call の持ち主の記録で、新しい接続の Call に触れない)
	/// - 成功なら次の曲を始める。復元の接続なら保存されていた曲を、回復中なら今の曲を、保存した位置から再生する
	/// - 失敗なら通知し、`?leave` と同じくキューと `playback_state` を消して Idle に戻る
	///   (接続の前に問い合わせが終わってキューに入った曲を、次のセッションで再生しないため)
	/// - 復元の接続の失敗はキューを残す。保存されていた曲をキューの先頭へ戻し、`playback_state` を消す
	///   (`on_restore_connect_failed`、起動時の復元の手順)
	/// - 回復中の失敗は `on_rejoin_failed` が処理する
	///
	/// # 引数
	/// - `session`: 接続を起動したときのセッションの番号
	/// - `result`: 接続の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.on_connected(session, result).await;
	/// ```
	pub(super) async fn on_connected(
		&mut self,
		session: u64,
		result: Result<VoiceLink, AudioError>,
	) {
		let expected = session == self.session
			&& matches!(
				self.state,
				PlayerState::Connecting | PlayerState::Recovering
			);
		let rejoining = self.state == PlayerState::Recovering;
		match result {
			Ok(VoiceLink(voice)) if !expected => {
				tracing::debug!(guild = self.guild.get(), session, "古い接続を切断します");
				let limit = self.voice_limits().disconnect();
				tokio::spawn(disconnect_within(self.guild, limit, voice));
			}
			Err(error) if !expected => {
				tracing::debug!(guild = self.guild.get(), session, %error, "古い接続の失敗を無視します");
			}
			Ok(VoiceLink(voice)) => {
				self.attach_voice(voice);
				if let Some(startup) = self.startup.as_mut() {
					startup.connected = Some(startup.opened.elapsed());
				}
				if rejoining {
					self.on_rejoined().await;
				} else {
					if std::mem::take(&mut self.web_connect) {
						self.record_late(true, plain(operate::web_keys::JOINED));
					}
					self.state = PlayerState::Preparing;
					match self.pending_restore.take() {
						Some(saved) => self.start_restored(saved).await,
						None => self.start_next().await,
					}
				}
			}
			Err(error) if rejoining => self.on_rejoin_failed(error).await,
			Err(error) => {
				tracing::warn!(guild = self.guild.get(), %error, "ボイスチャンネルに接続できません");
				if let Some(saved) = self.pending_restore.take() {
					self.on_restore_connect_failed(saved).await;
					return;
				}
				if let Some(channels) = self.channels {
					let notice = match &error {
						AudioError::Denied(denial) => denial_notice(denial, channels.voice),
						_ => plain(keys::CONNECT_FAILED),
					};
					if std::mem::take(&mut self.web_connect) {
						self.record_late(false, notice.clone());
						self.notify_outcome(channels.text, notice);
						// 画面からの参加は残したキューを流すためのものなので、失敗してもキューを消さない
						self.leave().await;
						return;
					}
					self.notify_outcome(channels.text, notice);
				}
				// 削除の失敗は leave_and_clear がログに残す。接続の失敗はすでに通知した
				let _ = self.leave_and_clear().await;
			}
		}
	}

	/// キューが空のときの処理。問い合わせ待ちがあれば Preparing で待ち、無ければ待つか退出する。
	///
	/// - キューを読み切った (`completed`) とき、接続していて `playback.linger_secs` が 0 でなければ、
	///   退出せずにその秒数だけ Preparing のまま待つ (`linger`)。待つ間の `?p` は接続を省いて次の曲へ進む
	/// - 待たずに退出したら、退出の後にセッションのテキストチャンネルへ `play.completed` を送る。待つときは待ち始めに送る。
	///   ただし `completed` が false のとき、またはこのセッションで 1 曲も今の曲にしていないときは送らない
	///   (例: 最初の `?p` の問い合わせの失敗、ライブ配信を断ったとき。失敗の通知はすでに出ている)
	/// - 1 曲も今の曲にしていないのに準備中のメッセージが残っていれば (接続を待つ間に `?clear` されたなど)、
	///   `error.queue_empty` で置き換える
	///
	/// # 引数
	/// - `completed`: キューを読み切って空になったら true。取り出しが DB のエラーで失敗したら false
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.wait_or_leave(true).await;
	/// ```
	pub(super) async fn wait_or_leave(&mut self, completed: bool) {
		self.set_current(None);
		if self.pending_lookups > 0 {
			self.state = PlayerState::Preparing;
			return;
		}
		// 接続や準備を待つ間にキューが空になり、何も再生しなかった。準備中のメッセージを残さない
		if let Some(channel) = self
			.preparing_in
			.filter(|_| completed && !self.played_in_session)
		{
			self.notify_outcome(channel, plain(keys::QUEUE_EMPTY));
		}
		// 退出で消えるので、先に控える
		let channels = self.channels;
		let played = self.played_in_session;
		let linger = Duration::from_secs(self.deps.config.playback.linger_secs);
		let lingers = completed && !linger.is_zero() && self.voice.is_some();
		if let Some(channels) = channels.filter(|_| lingers) {
			tracing::debug!(
				guild = self.guild.get(),
				secs = linger.as_secs(),
				"キューを流し終えたため、接続したまま待ちます"
			);
			self.state = PlayerState::Preparing;
			self.slow = None;
			self.startup = None;
			self.linger = Some(Instant::now() + linger);
			if played {
				self.notify(channels.text, plain(keys::COMPLETED));
			}
			return;
		}
		self.leave().await;
		if let (Some(channels), true, true) = (channels, completed, played) {
			self.notify(channels.text, plain(keys::COMPLETED));
		}
	}

	/// 切断して Idle に戻る。キューと `playback_state` は消さない。
	///
	/// - キューが空になったときに使う (`playback_state` は取り出しのときに消してある)
	/// - `preload` 済みの曲があれば、切断の前にバックエンドから捨てる
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.leave().await;
	/// ```
	async fn leave(&mut self) {
		self.leave_while(std::future::ready(())).await;
	}

	/// `preload` 済みの曲を捨ててから、切断と `work` (DB の書き込みなど) を並行して行い、
	/// 両方の終わりを待って Idle に戻る。
	///
	/// - 退出の応答が、切断と書き込みの合計でなく長い方の時間で済むようにする
	/// - `work` はアクターを借りない future にする (`write` が返すもの)
	///
	/// # 引数
	/// - `work`: 切断と並行して待つ処理
	///
	/// # 戻り値
	/// `work` の結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// let result = self.leave_while(self.write(move |c| store::clear_session(c, guild))).await;
	/// ```
	pub(super) async fn leave_while<T>(&mut self, work: impl Future<Output = T>) -> T {
		self.drop_preload_before_leave().await;
		let guild = self.guild;
		let limit = self.voice_limits().disconnect();
		let session = self.voice.take();
		let disconnect = async move {
			if let Some(session) = session {
				disconnect_within(guild, limit, session).await;
			}
		};
		let ((), result) = tokio::join!(disconnect, work);
		self.reset_to_idle();
		result
	}

	/// 退出の前に、`preload` 済みの曲をバックエンドから捨てる (切断の前に行う)。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.drop_preload_before_leave().await;
	/// ```
	async fn drop_preload_before_leave(&mut self) {
		if let Some(track) = self.prefetch.take_stale_preload(None) {
			self.drop_preloaded(track).await;
		}
	}

	/// 切断して Idle に戻り、キューと `playback_state` を消す (`?leave`、自動退出、接続の失敗)。
	///
	/// - `preload` 済みの曲を捨ててから、切断と DB の削除を並行して行い、両方の終わりを待つ
	/// - 起動中の処理は止め、遅れて届いた結果はセッションの番号と世代で捨てる。退出の後に再生は始まらない
	/// - DB の削除に失敗したらログに残してエラーを返す (切断と Idle への遷移は済ませる)
	///
	/// # 戻り値
	/// キューと `playback_state` を消せたら `Ok(())`
	///
	/// # エラー
	/// 削除の失敗 (やり直しても失敗したとき)。呼び出し側は成功の通知の代わりに `error.save_failed` を送る
	///
	/// # 呼び出し例
	/// ```ignore
	/// let key = if self.leave_and_clear().await.is_ok() { keys::LEFT } else { keys::SAVE_FAILED };
	/// ```
	pub(super) async fn leave_and_clear(&mut self) -> Result<(), DbError> {
		let guild = self.guild;
		let clear = self.write(move |c| store::clear_session(c, guild));
		let result = self.leave_while(clear).await;
		if let Err(error) = &result {
			tracing::error!(guild = guild.get(), %error, "退出の後にキューと再生状態を消せません");
		}
		result
	}

	/// 今の曲をキューの先頭へ戻し、`playback_state` を消してから、切断して Idle に戻る。キューは残す。
	///
	/// - 取得の不調や YouTube の利用制限で再生を止めるとき、回復の再接続に失敗したときに使う。利用者は `?p` でキューの先頭から再開できる
	/// - 戻すのは今の曲だけで、位置は残さない (次の再生は先頭から)
	/// - 書き込みと切断は並行して行う
	/// - DB の書き込みに失敗したらログに残してエラーを返す (切断と Idle への遷移は済ませる)
	///
	/// # 戻り値
	/// 曲を戻して `playback_state` を消せたら `Ok(())`
	///
	/// # エラー
	/// 書き込みの失敗 (やり直しても失敗したとき)。呼び出し側は案内の代わりに `error.save_failed` を送る
	///
	/// # 呼び出し例
	/// ```ignore
	/// let key = if self.leave_keeping_queue().await.is_ok() { keys::REJOIN_FAILED } else { keys::SAVE_FAILED };
	/// ```
	pub(super) async fn leave_keeping_queue(&mut self) -> Result<(), DbError> {
		let guild = self.guild;
		let item = self.current.as_ref().map(|current| current.item.clone());
		let requeue = self.write(move |c| store::requeue_current(c, guild, item.as_ref()));
		let result = self.leave_while(requeue).await;
		if let Err(error) = &result {
			tracing::error!(guild = guild.get(), %error, "今の曲をキューへ戻せません");
		}
		result
	}

	/// 音声セッションを切断する。失敗とタイムアウトはログに残すだけ。
	///
	/// - 上限は `VoiceLimits::disconnect` (バックエンドの Call の停止と削除の上限の合計より長い)
	///
	/// # 引数
	/// - `session`: 切断するセッション
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.disconnect_session(session).await;
	/// ```
	pub(super) async fn disconnect_session(&mut self, session: Box<dyn VoiceSession>) {
		let limit = self.voice_limits().disconnect();
		disconnect_within(self.guild, limit, session).await;
	}

	/// セッションの状態を捨てて Idle に戻る。起動中の処理も止める。
	///
	/// # 呼び出し例
	/// ```ignore
	/// self.reset_to_idle();
	/// ```
	fn reset_to_idle(&mut self) {
		self.state = PlayerState::Idle;
		self.channels = None;
		self.set_current(None);
		self.played_in_session = false;
		self.slow = None;
		self.alone = None;
		self.pending_lookups = 0;
		self.settings = None;
		self.prefetch.clear();
		self.sup.end_session();
		self.save_at = None;
		self.pending_restore = None;
		self.startup = None;
		self.linger = None;
		self.preparing_in = None;
		self.first_audio_from = None;
		self.web_connect = false;
		self.abort_session_tasks();
	}
}

/// 確認が断った参加の結果を使わずに切断する。待たずに返す。
///
/// - 参加が終わっていれば (`joined`)、その接続を別タスクで切断する
/// - まだなら (`joined` が None)、残りの参加 (`joining`) の終わりを別タスクで待ち、接続できていたら切断する
///   (Songbird の参加は future を捨てても続くため、捨てずに最後まで待つ)
///
/// # 引数
/// - `guild`: ログに出すギルド
/// - `limit`: 切断の上限時間 (`VoiceLimits::disconnect`)
/// - `joined`: 終わった参加の結果。まだなら None
/// - `joining`: 参加の future (`joined` があれば使わない)
///
/// # 呼び出し例
/// ```ignore
/// abandon_join(guild, disconnect_limit, joined, joining);
/// ```
fn abandon_join(
	guild: GuildId,
	limit: Duration,
	joined: Option<Result<Box<dyn VoiceSession>, AudioError>>,
	joining: VoiceCall<'static, Box<dyn VoiceSession>>,
) {
	tokio::spawn(async move {
		let joined = match joined {
			Some(joined) => joined,
			None => joining.await,
		};
		if let Ok(voice) = joined {
			tracing::debug!(guild = guild.get(), "確認が断った参加の接続を切断します");
			disconnect_within(guild, limit, voice).await;
		}
	});
}

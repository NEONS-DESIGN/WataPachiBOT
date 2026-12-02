//! セッションからアクターへ送るイベントの組み立てと送り口。
//!
//! - `EventSink` はセッションごとの「開いている」印と、メールボックスが満杯のときの待ち行列を持つ
//! - `ended_event` と `disconnect_kind` は Songbird の状態からアクターへのイベントを決める (純粋)
//! - `is_left_channel` と `disconnect_is_left` は、切断が移動の前のチャンネルの接続の終わりかを決める (純粋)
//! - `moved_channel` は、新しい接続が外からの移動 (利用者が Bot を別のチャンネルへ移した) かを決める (純粋)
//! - `settle_call_channel` は、切断の報告の後に Gateway の移動・切断の知らせが遅れて届くのを待ち、Call のチャンネルを決める

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use songbird::events::context_data::DisconnectReason;
use songbird::model::CloseCode as VoiceCloseCode;
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::audio::backend::{AudioError, AudioEvent, DisconnectKind, TrackId};
use crate::audio::chunked::ChunkFailure;
use crate::domain::GuildId;
use crate::guild::message::GuildMessage;

/// チャンネルが分からないことを表す値 (`EventSink::voice_channel`)。
const UNKNOWN_CHANNEL: u64 = 0;

/// 切断の報告の後に、Call のチャンネルの変化 (Gateway の知らせ) を待つ長さと、確かめ直す間隔。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettleLimits {
	/// 待つ上限
	pub wait: Duration,
	/// Call のチャンネルを確かめ直す間隔
	pub poll: Duration,
}

/// `CoreHandler` が切断の報告の後に待つ長さと間隔。
///
/// - 利用者が Bot を別のチャンネルへ移すと、前のチャンネルの音声の接続の終わりと、Gateway の VoiceStateUpdate は
///   別々の経路で届く。接続の終わりが先に届いても、移動の知らせが届くまで決めずに待つ
/// - 本当の切断 (追い出し・通信の失敗) のアクターへの知らせは、最長でこの長さだけ遅れる
/// - 設定項目に無いため固定値にする
pub const MOVE_SETTLE: SettleLimits = SettleLimits {
	wait: Duration::from_millis(1500),
	poll: Duration::from_millis(50),
};

/// 切断が、移動の前のチャンネルの接続の終わりかを決める。
///
/// - `?move` で別のチャンネルへ移ると、Discord は前のチャンネルの音声の接続を 4022 (`CallTerminated`) で閉じる。
///   Songbird が新しい接続を始める前にこれを受けると、今の接続の切断として報告する
/// - 報告に付くチャンネルが、セッションの今のチャンネル (移動先) と違えば、前のチャンネルの終わりとみなす
/// - 今のチャンネルが分からなければ (試験の Call など) 前のチャンネルとはみなさない
///
/// # 引数
/// - `current`: セッションの今のチャンネル (`EventSink::voice_channel`)。0 は不明
/// - `disconnected`: 切断の報告に付いたチャンネル (`DisconnectData::channel_id`)
///
/// # 戻り値
/// 前のチャンネルの終わりなら true
///
/// # 例
/// `if is_left_channel(sink.voice_channel(), data.channel_id.get()) { /* 切断として扱わない */ }`
pub fn is_left_channel(current: u64, disconnected: u64) -> bool {
	current != UNKNOWN_CHANNEL && current != disconnected
}

/// 切断の時点で Songbird の Call が持っていたチャンネル (`Call::current_channel`) の見え方。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallChannel {
	/// Call を確かめられなかった (Call が無い、ロックが時間内に取れない)
	Unknown,
	/// Call がどのチャンネルにも居ない (Discord の操作で切断された)
	Left,
	/// Call が居るチャンネル
	In(u64),
}

/// 切断が、移動 (`?move`、または利用者が Discord の画面で Bot を別のチャンネルへ移したこと) の前の
/// チャンネルの接続の終わりかを決める。
///
/// - Songbird は Gateway の VoiceStateUpdate を受けた時点で Call のチャンネルを移動先にし、続けて新しい接続を作る。
///   Call が切断の報告と別のチャンネルに居れば、前のチャンネルの終わりとみなす
/// - Call が切断の報告と同じチャンネルに居る、またはどこにも居なければ、今の接続の本当の切断
/// - Call を確かめられなければ、セッションの今のチャンネルで決める (`is_left_channel`)
///
/// # 引数
/// - `sink`: セッションの今のチャンネル (`EventSink::voice_channel`)。0 は不明
/// - `call`: 切断の時点の Call のチャンネル
/// - `disconnected`: 切断の報告に付いたチャンネル (`DisconnectData::channel_id`)
///
/// # 戻り値
/// 前のチャンネルの終わりなら true
///
/// # 例
/// `if disconnect_is_left(sink.voice_channel(), CallChannel::In(30), 20) { /* 切断として扱わない */ }`
pub fn disconnect_is_left(sink: u64, call: CallChannel, disconnected: u64) -> bool {
	match call {
		CallChannel::In(channel) => channel != disconnected,
		CallChannel::Left => false,
		CallChannel::Unknown => is_left_channel(sink, disconnected),
	}
}

/// 切断の報告の後に Call のチャンネルの変化を待った結果 (ログ用)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettleOutcome {
	/// Call が別のチャンネルへ移った (外からの移動)
	Moved,
	/// Call がどこにも居なくなった (追い出し)
	Kicked,
	/// 上限まで報告と同じチャンネルのまま
	Unchanged,
	/// 途中で Call を確かめられなくなった
	Unknown,
}

/// 待った後に見た Call のチャンネルから、待った結果を決める。
///
/// # 引数
/// - `call`: 最後に見た Call のチャンネル (報告と別の値)
///
/// # 例
/// `let outcome = settle_outcome(CallChannel::Left);`
fn settle_outcome(call: CallChannel) -> SettleOutcome {
	match call {
		CallChannel::In(_) => SettleOutcome::Moved,
		CallChannel::Left => SettleOutcome::Kicked,
		CallChannel::Unknown => SettleOutcome::Unknown,
	}
}

/// 待った時間と結果を info のログに出す。本番で待ちの長さの分布を集めるため。
///
/// # 引数
/// - `disconnected`: 切断の報告に付いたチャンネル
/// - `waited`: 最初に確かめてから決めるまでの時間
/// - `outcome`: 待った結果
///
/// # 例
/// `log_settled(channel, waited, SettleOutcome::Moved);`
fn log_settled(disconnected: u64, waited: Duration, outcome: SettleOutcome) {
	tracing::info!(
		channel = disconnected,
		waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
		?outcome,
		"切断の報告の後に Call のチャンネルの変化を待ちました"
	);
}

/// 切断の報告の後に、Call のチャンネルを決める。
///
/// - Call が切断の報告と同じチャンネルに居れば、`limits.wait` まで `limits.poll` ごとに確かめ直し、
///   Call が別のチャンネルへ移る (外からの移動の Gateway の知らせが遅れて届いた) か、どこにも居なくなる
///   (追い出された) のを待つ。待つ間に変わらなければ、最後に見たチャンネル (報告と同じ) を返す
/// - 待ったときは、待った時間と結果 (移動・追い出し・上限まで変わらず) を info のログに出す
/// - それ以外 (別のチャンネル、どこにも居ない、確かめられない) は待たずに返す
/// - 返した値は `disconnect_is_left` に渡す
///
/// # 引数
/// - `disconnected`: 切断の報告に付いたチャンネル (`DisconnectData::channel_id`)
/// - `limits`: 待つ上限と確かめ直す間隔
/// - `observe`: Call のチャンネルを確かめる処理 (`CoreHandler::observe_call`)。呼ぶたびに今の値を返す
///
/// # 戻り値
/// 決めた Call のチャンネル
///
/// # 例
/// `let call = settle_call_channel(channel, MOVE_SETTLE, || self.observe_call()).await;`
pub async fn settle_call_channel<F, Fut>(
	disconnected: u64,
	limits: SettleLimits,
	mut observe: F,
) -> CallChannel
where
	F: FnMut() -> Fut,
	Fut: Future<Output = CallChannel>,
{
	let started = tokio::time::Instant::now();
	let deadline = started + limits.wait;
	let mut waiting = false;
	loop {
		let call = observe().await;
		let now = tokio::time::Instant::now();
		if call != CallChannel::In(disconnected) {
			if waiting {
				log_settled(disconnected, now - started, settle_outcome(call));
			}
			return call;
		}
		if now >= deadline {
			log_settled(disconnected, now - started, SettleOutcome::Unchanged);
			return call;
		}
		waiting = true;
		tokio::time::sleep(limits.poll.min(deadline - now)).await;
	}
}

/// 新しい接続のチャンネルが、セッションの今のチャンネルと違うか (外から別のチャンネルへ移された)。
///
/// - `?move` はセッションの今のチャンネルを参加の前に移動先にするため、ここでは違いにならない
/// - 今のチャンネルが分からなければ (試験の Call など) 移動とみなさない
///
/// # 引数
/// - `sink`: セッションの今のチャンネル。0 は不明
/// - `connected`: 接続のイベントに付いたチャンネル (`ConnectData::channel_id`)
///
/// # 戻り値
/// 移されていれば移動先のチャンネル
///
/// # 例
/// `if let Some(channel) = moved_channel(sink.voice_channel(), data.channel_id.get()) { ... }`
pub fn moved_channel(sink: u64, connected: u64) -> Option<u64> {
	(sink != UNKNOWN_CHANNEL && connected != UNKNOWN_CHANNEL && sink != connected)
		.then_some(connected)
}

/// 終わった曲のイベントを決める。
///
/// - `ChunkFailure` に失敗が記録されていれば `TrackFailed`、無ければ `TrackEnded`
///
/// # 引数
/// - `track`: 終わった曲
/// - `failure`: 入力 (`ChunkedRequest`、`PipeInput`) の失敗の記録。None は記録が無い入力
///
/// # 戻り値
/// アクターへ送るイベント
///
/// # 例
/// `let event = ended_event(track, failure.as_ref());`
pub fn ended_event(track: TrackId, failure: Option<&ChunkFailure>) -> AudioEvent {
	match failure.and_then(ChunkFailure::get) {
		Some(error) => AudioEvent::TrackFailed {
			track,
			error: AudioError::Failed(error.to_string()),
		},
		None => AudioEvent::TrackEnded { track },
	}
}

/// Songbird の切断の理由を、アクターに伝える切断の種類に変える。
///
/// - Discord に切られた (`WsClosed(Disconnected)`、4014) と、切断の要求 (`Requested`、
///   利用者による移動・追い出しを含む) は `Kicked`
/// - それ以外 (タイムアウト、通信の失敗、理由なし) は `Lost`
///
/// # 引数
/// - `reason`: `DisconnectData::reason`
///
/// # 戻り値
/// 切断の種類
///
/// # 例
/// `let kind = disconnect_kind(data.reason);`
pub fn disconnect_kind(reason: Option<DisconnectReason>) -> DisconnectKind {
	match reason {
		Some(DisconnectReason::WsClosed(Some(VoiceCloseCode::Disconnected)))
		| Some(DisconnectReason::Requested) => DisconnectKind::Kicked,
		_ => DisconnectKind::Lost,
	}
}

/// メールボックスが空かなくても捨てずに待ち続けるイベントか。
///
/// - 曲の終わり (`TrackEnded`・`TrackFailed`)、切断 (`Disconnected`)、外からの移動 (`Moved`) は、
///   捨てるとアクターが再生中・準備中のまま止まる、切断に気づかない、宛先が古いままになる
/// - 開始 (`TrackStarted`) と自動の再接続 (`Reconnected`) は、捨ててもアクターの状態は進む
///   (健全性の猶予が始まらないか、ログが欠けるだけ)
///
/// # 引数
/// - `event`: 送るイベント
///
/// # 戻り値
/// 捨てないなら true
///
/// # 例
/// `if must_deliver(&event) { /* 上限を過ぎても待つ */ }`
pub fn must_deliver(event: &AudioEvent) -> bool {
	match event {
		AudioEvent::TrackEnded { .. }
		| AudioEvent::TrackFailed { .. }
		| AudioEvent::Disconnected { .. }
		| AudioEvent::Moved { .. } => true,
		AudioEvent::TrackStarted { .. } | AudioEvent::Reconnected => false,
	}
}

/// メールボックスの空きを待った結果。
enum Reserved<'a> {
	/// 空きを得た
	Permit(mpsc::Permit<'a, GuildMessage>),
	/// アクターが終わっていた
	Closed,
	/// 上限の時間を過ぎた
	TimedOut,
}

/// メールボックスが満杯の間に積んだイベント。`EventSink` の複製で共有する。
#[derive(Default)]
struct Backlog {
	/// 送る順に並べたイベント
	queue: VecDeque<AudioEvent>,
	/// 待ち行列を送るタスクが動いているか。true の間は `emit` もその場で送らずに積む
	draining: bool,
	/// アクターがセッションを受け取るまで送らずに積むか (`EventSink::deferred`、`arm` で解く)
	held: bool,
}

/// セッションからアクターへイベントを送る口。「開いている」印を持つ。
///
/// - 閉じた後は何も送らない。閉じるのは `disconnect` とセッションの破棄
/// - その場で送れなければ (メールボックスが満杯)、待ち行列に積み、別タスクが `send_timeout` を上限に
///   1 件ずつ待って送る (捨てない)。待ち行列がある間の後続も積むため、届く順序は `emit` の順のまま
/// - 上限を超えたら、捨てられないイベント (`must_deliver`) はログに残して待ち続け、それ以外は捨てる
/// - 捨てた、またはアクターが終わっていたら、種類と曲をログに残す
/// - `deferred` で作った送り口は、`arm` までイベントを送らずに積む。接続の直後 (アクターがセッションを
///   受け取る前) のイベントを、アクターがセッションを持ってから順に届けるため
///
/// 呼び出し方:
/// ```ignore
/// let sink = EventSink::new(guild, events_tx, send_timeout);
/// sink.emit(AudioEvent::Reconnected);
/// sink.close();
/// ```
#[derive(Clone)]
pub struct EventSink {
	guild: GuildId,
	open: Arc<AtomicBool>,
	/// 音声の接続がつながっているか。`DriverDisconnect` で false、`DriverConnect` と `DriverReconnect` で true にする
	link_up: Arc<AtomicBool>,
	tx: mpsc::Sender<GuildMessage>,
	send_timeout: Duration,
	backlog: Arc<std::sync::Mutex<Backlog>>,
	/// セッションの今のボイスチャンネル (移動中は移動先)。0 は不明
	voice_channel: Arc<AtomicU64>,
	/// 前のチャンネルの終わりとして、アクターへ送らなかった切断があったか (移動に失敗したときに送り直す)
	held_disconnect: Arc<AtomicBool>,
}

impl EventSink {
	/// 開いた状態の送信口を作る。
	///
	/// # 引数
	/// - `guild`: ログに出すサーバー
	/// - `tx`: アクターのメールボックス
	/// - `send_timeout`: 1 件の送信を待つ上限
	///
	/// # 例
	/// `let sink = EventSink::new(guild, tx, Duration::from_secs(5));`
	pub fn new(guild: GuildId, tx: mpsc::Sender<GuildMessage>, send_timeout: Duration) -> Self {
		Self {
			guild,
			open: Arc::new(AtomicBool::new(true)),
			link_up: Arc::new(AtomicBool::new(true)),
			tx,
			send_timeout,
			backlog: Arc::new(std::sync::Mutex::new(Backlog::default())),
			voice_channel: Arc::new(AtomicU64::new(UNKNOWN_CHANNEL)),
			held_disconnect: Arc::new(AtomicBool::new(false)),
		}
	}

	/// `arm` までイベントを送らずに積む送信口を作る。接続 (`SongbirdBackend::connect`) が使う。
	///
	/// - 接続のタスクがアクターへセッションを渡すより先にイベントを送ると、アクターはセッションを持たない
	///   状態で受け取り、切断などを取りこぼす。アクターがセッションを持った直後に `arm` を呼ぶ
	/// - アクターが受け取らなかったセッション (古い接続) は `arm` されず、積んだイベントは送られない
	///
	/// # 引数
	/// - `guild`: ログに出すサーバー
	/// - `tx`: アクターのメールボックス
	/// - `send_timeout`: 1 件の送信を待つ上限
	///
	/// # 例
	/// `let sink = EventSink::deferred(guild, tx, Duration::from_secs(5));`
	pub fn deferred(
		guild: GuildId,
		tx: mpsc::Sender<GuildMessage>,
		send_timeout: Duration,
	) -> Self {
		let sink = Self::new(guild, tx, send_timeout);
		sink.lock_backlog().held = true;
		sink
	}

	/// 積んでいたイベントを送り始め、以後はその場で送る。何度呼んでもよい。
	///
	/// - 積んだイベントは別タスク (`drain`) が順に送る。ランタイムの外では送れずログに残す
	///
	/// # 例
	/// `sink.arm();`
	pub fn arm(&self) {
		let mut backlog = self.lock_backlog();
		if !backlog.held {
			return;
		}
		backlog.held = false;
		if backlog.queue.is_empty() || backlog.draining {
			return;
		}
		let Ok(runtime) = tokio::runtime::Handle::try_current() else {
			tracing::warn!(
				guild = self.guild.get(),
				dropped = backlog.queue.len(),
				"ランタイムの外のため積んだイベントを送れません"
			);
			backlog.queue.clear();
			return;
		};
		backlog.draining = true;
		drop(backlog);
		runtime.spawn(self.clone().drain());
	}

	/// セッションの今のボイスチャンネル。0 は不明。
	///
	/// # 例
	/// `let current = sink.voice_channel();`
	pub fn voice_channel(&self) -> u64 {
		self.voice_channel.load(Ordering::SeqCst)
	}

	/// セッションの今のボイスチャンネルを記録する。接続の直後と、移動を始める前と失敗した後に呼ぶ。
	///
	/// # 引数
	/// - `channel`: チャンネルの ID。0 は不明
	///
	/// # 例
	/// `sink.set_voice_channel(channel.get());`
	pub fn set_voice_channel(&self, channel: u64) {
		self.voice_channel.store(channel, Ordering::SeqCst);
	}

	/// 前のチャンネルの終わりとして、切断を送らなかったことを記録する。
	///
	/// # 例
	/// `sink.hold_disconnect();`
	pub fn hold_disconnect(&self) {
		self.held_disconnect.store(true, Ordering::SeqCst);
	}

	/// 送らなかった切断があったかを返し、記録を消す。
	///
	/// # 例
	/// `if sink.take_held_disconnect() { sink.emit(AudioEvent::Disconnected { reason: DisconnectKind::Lost }); }`
	pub fn take_held_disconnect(&self) -> bool {
		self.held_disconnect.swap(false, Ordering::SeqCst)
	}

	/// ログに出すサーバー。
	///
	/// # 例
	/// `tracing::warn!(guild = sink.guild().get(), "...");`
	pub(super) fn guild(&self) -> GuildId {
		self.guild
	}

	/// 音声の接続がつながっているか。
	///
	/// - 切れている間、Songbird は曲への命令 (`get_info` など) を処理しない (ミキサーが待機側へ移るため)。
	///   呼び出し側は待たずに諦める判断に使う
	///
	/// # 例
	/// `if !sink.link_up() { return Err(AudioError::NotConnected); }`
	pub fn link_up(&self) -> bool {
		self.link_up.load(Ordering::SeqCst)
	}

	/// 音声の接続の状態を記録する。
	///
	/// # 例
	/// `sink.set_link_up(false);`
	pub fn set_link_up(&self, up: bool) {
		self.link_up.store(up, Ordering::SeqCst);
	}

	/// 開いているか。
	///
	/// # 例
	/// `if sink.is_open() { ... }`
	pub fn is_open(&self) -> bool {
		self.open.load(Ordering::SeqCst)
	}

	/// 印を閉じる。以後のイベントは送らない。何度呼んでもよい。
	///
	/// # 例
	/// `sink.close();`
	pub fn close(&self) {
		self.open.store(false, Ordering::SeqCst);
	}

	/// イベントを送る。閉じていれば捨てる。
	///
	/// - 呼び出し元を待たせない。待ち行列が空ならその場で送り、メールボックスが満杯のときだけ
	///   待ち行列に積んで tokio のタスク (`drain`) に送らせる。ランタイムの外では送れずログに残す
	/// - 待ち行列があれば、その場で送れる状態でも後ろに積む (先に積んだイベントを追い越さない)
	///
	/// # 引数
	/// - `event`: 送るイベント
	///
	/// # 例
	/// `sink.emit(AudioEvent::TrackEnded { track });`
	pub fn emit(&self, event: AudioEvent) {
		if !self.is_open() {
			tracing::debug!(
				guild = self.guild.get(),
				?event,
				"閉じたセッションのイベントを捨てます"
			);
			return;
		}
		let mut backlog = self.lock_backlog();
		if backlog.draining || backlog.held {
			backlog.queue.push_back(event);
			return;
		}
		let event = match self.tx.try_send(GuildMessage::Audio(event)) {
			Ok(()) => return,
			Err(mpsc::error::TrySendError::Closed(_)) => {
				tracing::warn!(
					guild = self.guild.get(),
					"アクターが終了しているためイベントを捨てます"
				);
				return;
			}
			Err(mpsc::error::TrySendError::Full(GuildMessage::Audio(event))) => event,
			Err(mpsc::error::TrySendError::Full(_)) => return,
		};
		let Ok(runtime) = tokio::runtime::Handle::try_current() else {
			tracing::warn!(
				guild = self.guild.get(),
				?event,
				"ランタイムの外のためイベントを送れません"
			);
			return;
		};
		backlog.queue.push_back(event);
		backlog.draining = true;
		drop(backlog);
		runtime.spawn(self.clone().drain());
	}

	/// 待ち行列をロックする。毒されていても中身を使う (イベントを捨てないため)。
	///
	/// # 例
	/// `let mut backlog = self.lock_backlog();`
	fn lock_backlog(&self) -> std::sync::MutexGuard<'_, Backlog> {
		self.backlog
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
	}

	/// 待ち行列のイベントを先頭から 1 件ずつ送る。空になったら終わる。
	///
	/// - 1 件ごとに `send_timeout` を上限にメールボックスの空きを待つ (`reserve`)。空きを得てから
	///   先頭を取り出して送るため、待ちの間に積まれたイベントも順序を保つ
	/// - 上限を超えたイベントは捨ててログに残し、次へ進む。ただし捨てられないイベント (`must_deliver`) は、
	///   アクターが終わるまで空きを待ち続ける (アクターは 1 つの音声の呼び出しを上限より長く待つことがあるため)
	/// - 閉じた、またはアクターが終わっていたら、残りを捨てて終わる
	///
	/// # 例
	/// `runtime.spawn(self.clone().drain());`
	async fn drain(self) {
		loop {
			let critical = self.lock_backlog().queue.front().is_some_and(must_deliver);
			let permit = if self.is_open() {
				Some(self.reserve(critical).await)
			} else {
				None
			};
			let mut backlog = self.lock_backlog();
			let Some(event) = backlog.queue.pop_front() else {
				backlog.draining = false;
				return;
			};
			match permit {
				Some(Reserved::Permit(permit)) if self.is_open() => {
					permit.send(GuildMessage::Audio(event))
				}
				Some(Reserved::Closed) => {
					tracing::warn!(
						guild = self.guild.get(),
						?event,
						dropped_after = backlog.queue.len(),
						"アクターが終了しているためイベントを捨てます"
					);
					backlog.queue.clear();
				}
				Some(Reserved::TimedOut) => tracing::warn!(
					guild = self.guild.get(),
					?event,
					"アクターのメールボックスが空かないためイベントを捨てます"
				),
				_ => {
					tracing::debug!(
						guild = self.guild.get(),
						?event,
						dropped_after = backlog.queue.len(),
						"閉じたセッションのイベントを捨てます"
					);
					backlog.queue.clear();
				}
			}
			if backlog.queue.is_empty() {
				backlog.draining = false;
				return;
			}
		}
	}

	/// メールボックスの空きを待つ。上限は `send_timeout`。
	///
	/// - `critical` なら、上限を過ぎてもログに残して待ち続ける (アクターが終われば `Closed`)
	///
	/// # 引数
	/// - `critical`: 捨てられないイベントの空きを待つか (`must_deliver`)
	///
	/// # 戻り値
	/// 空き、アクターの終わり、または時間切れ
	///
	/// # 例
	/// `let reserved = self.reserve(must_deliver(&event)).await;`
	async fn reserve(&self, critical: bool) -> Reserved<'_> {
		let reserved = match timeout(self.send_timeout, self.tx.reserve()).await {
			Ok(reserved) => reserved,
			Err(_) if critical => {
				tracing::warn!(
					guild = self.guild.get(),
					"アクターのメールボックスが空きません。捨てられないイベントのため待ち続けます"
				);
				self.tx.reserve().await
			}
			Err(_) => return Reserved::TimedOut,
		};
		match reserved {
			Ok(permit) => Reserved::Permit(permit),
			Err(_) => Reserved::Closed,
		}
	}
}

//! SongbirdBackend の試験。
//!
//! - 接続の無い `Call::standalone` ではミキサーが曲を読み進めず、`TrackEvent` が届かない
//!   (2026-11-16 に確認)。そのため曲の再生と終わりのイベントは単体の変換
//!   (`ended_event`、`disconnect_kind`、`TrackGate`、`EventSink`) で確かめ、実機の確認は Discord で行う
//! - `TrackId` の払い出しと InputFactory の組み立ては、接続の無い Call でも確かめられる

#[path = "support/hls_input.rs"]
mod hls_input_support;
#[path = "support/hls_server.rs"]
mod hls_server;
#[path = "support/http_client.rs"]
mod http_client;
#[path = "support/python.rs"]
mod python;
#[path = "support/range_server.rs"]
mod range_server;
#[path = "support/wav.rs"]
mod wav;

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use songbird::driver::retry::Retry;
use songbird::events::context_data::DisconnectReason;
use songbird::input::{Input, LiveInput};
use songbird::model::CloseCode as VoiceCloseCode;
use songbird::tracks::{PlayMode, ReadyState, TrackState};
use songbird::Call;
use tokio::sync::{mpsc, Mutex};
use twilight_model::id::Id;
use watapachi_bot::audio::backend::AudioBackend;
use watapachi_bot::audio::backend::{AudioError, AudioEvent, DisconnectKind, PlayRequest, TrackId};
use watapachi_bot::audio::chunked::{
	ChunkConfig, ChunkError, ChunkFailure, UrlRefresher, EXPIRY_RECHECK_INTERVAL,
};
use watapachi_bot::audio::first_chunk::FirstChunks;
use watapachi_bot::audio::hls::{Encryption, HlsRefreshConfig};
use watapachi_bot::audio::limits::{VoiceLimits, OUTER_MARGIN};
use watapachi_bot::audio::pipe::PipeSpec;
use watapachi_bot::audio::songbird_backend::{
	disconnect_is_left, disconnect_kind, effective_position, ended_event, is_left_channel,
	moved_channel, must_deliver, session_from_call, settle_call_channel, track_start_ready,
	BuiltInput, CallChannel, CallOwners, CallPort, EventSink, InputCancel, InputFactory,
	SongbirdBackend, TrackGate, MOVE_SETTLE,
};
use watapachi_bot::config::{HlsSourceConfig, SoundCloudConfig, VoiceConfig};
use watapachi_bot::domain::ChannelId;
use watapachi_bot::domain::{GuildId, ResolveError, ResolvedStream, TrackKey, TrackKind};
use watapachi_bot::guild::message::GuildMessage;
use watapachi_bot::net::guard::{guarded_client, is_blocked_ip, AddressFilter, GuardedClient};
use watapachi_bot::platform::job::Job;

use range_server::RangeServer;

/// イベントの送信を待つ上限。
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
/// 届かないことを確かめるときに待つ時間。
const QUIET: Duration = Duration::from_millis(500);
/// 試験で使う動画 ID。
const VIDEO_ID: &str = "dQw4w9WgXcQ";
/// 試験の PipeSpec の Cookie の指定 (本番の `--cookies-from-browser firefox` と同じ形)。
const TEST_COOKIE_ARGS: [&str; 2] = ["--cookies-from-browser", "firefox"];

/// 取り直しを常に失敗させる偽の UrlRefresher。
struct NoRefresh;

#[async_trait]
impl UrlRefresher for NoRefresh {
	async fn refresh(&self, _: &TrackKey, _: &str) -> Result<ResolvedStream, ResolveError> {
		Err(ResolveError::Unavailable)
	}
}

fn guild(id: u64) -> GuildId {
	Id::new(id)
}

fn voice() -> VoiceConfig {
	VoiceConfig {
		call_timeout_secs: 5,
		join_timeout_secs: 5,
		access_check_timeout_secs: 3,
		leave_confirm_timeout_ms: 2000,
	}
}

fn chunk_config() -> ChunkConfig {
	ChunkConfig {
		chunk_size: 64 * 1024,
		initial_chunk_size: 0,
		fetch_timeout: Duration::from_secs(5),
		refresh_timeout: Duration::from_secs(5),
		attempts: 2,
		refresh_margin: Duration::ZERO,
		available_wait_max: Duration::ZERO,
		expiry_recheck_interval: EXPIRY_RECHECK_INTERVAL,
	}
}

/// tests/fixtures 以下のファイルの絶対パス (文字列)。
fn fixture(name: &str) -> String {
	Path::new(env!("CARGO_MANIFEST_DIR"))
		.join("tests/fixtures")
		.join(name)
		.to_string_lossy()
		.into_owned()
}

/// 偽 yt-dlp を起動する InputFactory。直リンクの側は loopback を通す。
fn factory(watch_url: &str) -> Arc<InputFactory> {
	factory_with(http_client::new_client(), loopback_guarded(), watch_url)
}

/// 試験のサーバー (127.0.0.1) を通す、LAN を断る Client。
fn loopback_guarded() -> GuardedClient {
	let _ = rustls::crypto::ring::default_provider().install_default();
	guarded_client(
		AddressFilter::new(|ip| !ip.is_loopback() && is_blocked_ip(ip)),
		5,
	)
	.unwrap()
}

/// 本番の既定の `[soundcloud]` から作る取り直しの設定 (https の SoundCloud のホストだけを許し、試験の配信を許さない)。
fn default_soundcloud_hls() -> HlsRefreshConfig {
	HlsRefreshConfig::from_source(
		&HlsSourceConfig::from(&SoundCloudConfig::default()),
		Duration::from_secs(5),
		Encryption::Reject,
	)
}

/// 2 つの Client を指定して InputFactory を作る。HLS の側は既定の設定 (試験の配信を許さない)。
fn factory_with(
	client: reqwest::Client,
	guarded: GuardedClient,
	watch_url: &str,
) -> Arc<InputFactory> {
	Arc::new(factory_parts(
		client,
		guarded,
		http_client::new_client(),
		default_soundcloud_hls(),
		watch_url,
	))
}

/// すべての部品を指定して InputFactory を作る。SoundCloud とニコニコ動画の取り直しの設定はどちらも `hls`。
fn factory_parts(
	client: reqwest::Client,
	guarded: GuardedClient,
	hls_client: reqwest::Client,
	hls: HlsRefreshConfig,
	watch_url: &str,
) -> InputFactory {
	InputFactory {
		client,
		guarded_client: guarded,
		hls_client,
		refresher: Arc::new(NoRefresh),
		chunk: chunk_config(),
		hls_soundcloud: hls.clone(),
		hls_niconico: hls,
		pipe: Arc::new(ArcSwap::from_pointee(PipeSpec {
			python: python::test_python(),
			args: vec![fixture("fake_ytdlp.py")],
			cookie_args: TEST_COOKIE_ARGS.iter().map(|s| (*s).to_owned()).collect(),
			work: None,
		})),
		job: Arc::new(Job::new().unwrap()),
		watch_url: watch_url.to_owned(),
	}
}

fn resolved(url: &str) -> ResolvedStream {
	ResolvedStream {
		key: TrackKey(VIDEO_ID.to_owned()),
		title: "title".to_owned(),
		duration_s: Some(1),
		url: url.to_owned(),
		http_headers: BTreeMap::new(),
		filesize: 1024,
		format_id: "251".to_owned(),
		expires_at: None,
		available_at: None,
		is_live: false,
		protocol: "https".to_owned(),
		thumbnail: None,
		webpage_url: None,
		hls: None,
		hls_cookie: None,
	}
}

fn request(stream: Option<ResolvedStream>, use_pipe: bool) -> PlayRequest {
	PlayRequest {
		key: TrackKey(VIDEO_ID.to_owned()),
		stream,
		start_at: Duration::ZERO,
		volume: 0.5,
		use_pipe,
		paused: false,
	}
}

/// 受信口から次のイベントを待つ。
async fn next_event(rx: &mut mpsc::Receiver<GuildMessage>) -> Option<AudioEvent> {
	match tokio::time::timeout(SEND_TIMEOUT, rx.recv()).await {
		Ok(Some(GuildMessage::Audio(event))) => Some(event),
		_ => None,
	}
}

#[test]
fn ended_event_uses_chunk_failure() {
	let failure = ChunkFailure::default();
	assert_eq!(
		ended_event(TrackId(1), Some(&failure)),
		AudioEvent::TrackEnded { track: TrackId(1) }
	);
	failure.record_for_test(ChunkError::Forbidden);
	assert!(matches!(
		ended_event(TrackId(1), Some(&failure)),
		AudioEvent::TrackFailed {
			track: TrackId(1),
			error: AudioError::Failed(_)
		}
	));
	assert_eq!(
		ended_event(TrackId(2), None),
		AudioEvent::TrackEnded { track: TrackId(2) }
	);
}

#[test]
fn disconnect_kind_mapping() {
	assert_eq!(
		disconnect_kind(Some(DisconnectReason::WsClosed(Some(
			VoiceCloseCode::Disconnected
		)))),
		DisconnectKind::Kicked
	);
	assert_eq!(
		disconnect_kind(Some(DisconnectReason::Requested)),
		DisconnectKind::Kicked
	);
	assert_eq!(
		disconnect_kind(Some(DisconnectReason::TimedOut)),
		DisconnectKind::Lost
	);
	assert_eq!(
		disconnect_kind(Some(DisconnectReason::WsClosed(None))),
		DisconnectKind::Lost
	);
	assert_eq!(disconnect_kind(None), DisconnectKind::Lost);
}

#[test]
fn track_gate_finishes_once() {
	let failure = ChunkFailure::default();
	let gate = TrackGate::new(TrackId(7), Some(failure.clone()));
	assert_eq!(
		gate.start(),
		Some(AudioEvent::TrackStarted { track: TrackId(7) })
	);
	assert_eq!(gate.start(), None, "開始は最初の 1 回だけ");
	failure.record_for_test(ChunkError::Timeout);
	assert!(matches!(
		gate.finish(None),
		Some(AudioEvent::TrackFailed {
			track: TrackId(7),
			..
		})
	));
	assert_eq!(gate.finish(None), None, "終わりは 1 回だけ");
	assert_eq!(
		gate.finish(Some("decode")),
		None,
		"終わった後の失敗も送らない"
	);
}

#[test]
fn track_gate_play_error_is_failed() {
	let gate = TrackGate::new(TrackId(3), Some(ChunkFailure::default()));
	assert!(matches!(
		gate.finish(Some("probe failed")),
		Some(AudioEvent::TrackFailed {
			track: TrackId(3),
			error: AudioError::Failed(_)
		})
	));
	assert_eq!(gate.finish(None), None);
}

#[test]
fn silenced_gate_sends_nothing() {
	let gate = TrackGate::new(TrackId(4), None);
	gate.silence();
	assert_eq!(gate.start(), None);
	assert_eq!(gate.finish(None), None);
}

/// 曲の状態を作る。
fn track_state(playing: PlayMode, ready: ReadyState) -> TrackState {
	TrackState {
		playing,
		ready,
		..TrackState::default()
	}
}

#[test]
fn track_start_waits_for_playable() {
	// 準備済みの曲の再生 (`TrackEvent::Play`) は入力の準備の前に届きうる。準備中は開始としない
	let preparing = track_state(PlayMode::Play, ReadyState::Preparing);
	assert!(!track_start_ready(Some(&preparing)));
	let uninitialised = track_state(PlayMode::Play, ReadyState::Uninitialised);
	assert!(!track_start_ready(Some(&uninitialised)));
	// 準備ができて再生中なら開始 (Play と Playable のどちらで受けても)
	let playable = track_state(PlayMode::Play, ReadyState::Playable);
	assert!(track_start_ready(Some(&playable)));
	// 一時停止のまま準備ができただけでは開始としない
	let paused = track_state(PlayMode::Pause, ReadyState::Playable);
	assert!(!track_start_ready(Some(&paused)));
	assert!(!track_start_ready(None));
}

#[test]
fn outer_voice_limits_cover_inner_steps() {
	// 外側 (アクター) の上限は、内側 (バックエンド) の時間切れと後始末の合計より長い
	let config = VoiceConfig {
		call_timeout_secs: 10,
		join_timeout_secs: 15,
		access_check_timeout_secs: 3,
		leave_confirm_timeout_ms: 2000,
	};
	let limits = VoiceLimits::new(&config);
	let call = Duration::from_secs(10);
	let join = Duration::from_secs(15);
	assert_eq!(limits.call(), call);
	assert_eq!(limits.join(), join);
	// 接続: 前のセッションの切断の待ち (停止 → 削除) → 退出の知らせの待ち → 登録 → 参加
	// → (チャンネルの確かめ → 削除) または (時間切れ → 削除)
	let leave_confirm = Duration::from_millis(2000);
	assert_eq!(limits.leave_confirm(), leave_confirm);
	assert_eq!(
		limits.connect(),
		join + call * 5 + leave_confirm + OUTER_MARGIN
	);
	// 再生と準備: PipeInput の起動 → Call のロック
	assert_eq!(limits.play(), call * 2 + OUTER_MARGIN);
	// 移動: 参加だけ
	assert_eq!(limits.move_to(), join + OUTER_MARGIN);
	assert!(limits.move_to() > join);
	// 参加の前の確認: Bot の役職の取り直し (接続の上限には含めない)
	assert_eq!(limits.access(), Duration::from_secs(3) + OUTER_MARGIN);
	// 切断: Call の停止 → 削除
	assert_eq!(limits.disconnect(), call * 2 + OUTER_MARGIN);
	assert!(OUTER_MARGIN > Duration::ZERO);
}

#[test]
fn effective_position_holds_pending_start() {
	let start = Duration::from_secs(90);
	assert_eq!(effective_position(Duration::ZERO, Some(start)), start);
	assert_eq!(
		effective_position(Duration::from_secs(95), Some(start)),
		Duration::from_secs(95)
	);
	assert_eq!(
		effective_position(Duration::from_secs(3), None),
		Duration::from_secs(3)
	);
}

#[test]
fn gate_position_waits_for_start_seek() {
	let gate = TrackGate::new(TrackId(5), None);
	let start = Duration::from_secs(90);
	gate.set_pending_start(start);
	// シークが終わるまで Songbird の位置は 0 付近。開始位置を返す
	assert_eq!(gate.observe_position(Duration::ZERO), start);
	assert_eq!(gate.observe_position(Duration::from_millis(400)), start);
	// 開始位置に達したらシークが終わったとみなし、以後は観測した位置をそのまま返す
	assert_eq!(
		gate.observe_position(Duration::from_secs(91)),
		Duration::from_secs(91)
	);
	assert_eq!(
		gate.observe_position(Duration::from_secs(10)),
		Duration::from_secs(10),
		"利用者が前へシークした後は 0 側の値も返す"
	);
}

#[test]
fn cleared_pending_start_returns_observed() {
	let gate = TrackGate::new(TrackId(6), None);
	gate.set_pending_start(Duration::from_secs(90));
	gate.clear_pending_start();
	assert_eq!(
		gate.observe_position(Duration::from_secs(2)),
		Duration::from_secs(2)
	);
}

#[tokio::test]
async fn newer_session_owns_the_call() {
	let owners = CallOwners::default();
	let old = owners.claim(guild(1)).await;
	let new = owners.claim(guild(1)).await;
	let other = owners.claim(guild(2)).await;
	assert_ne!(old, new);
	assert!(
		!owners.is_owner(guild(1), old).await,
		"古いセッションは持ち主でない"
	);
	assert!(owners.is_owner(guild(1), new).await);
	assert!(owners.is_owner(guild(2), other).await, "サーバーごとに別");
	assert!(
		!owners.release(guild(1), old).await,
		"古いセッションは手放せない"
	);
	assert!(owners.is_owner(guild(1), new).await);
	assert!(owners.release(guild(1), new).await);
	assert!(!owners.is_owner(guild(1), new).await);
}

/// `?move` の後に Discord が前のチャンネルの接続を閉じた (4022) 切断は、前のチャンネルの終わりとみなすこと。
#[test]
fn disconnect_of_left_channel_is_recognized() {
	// 移動先が今のチャンネルで、切断の報告は前のチャンネル
	assert!(is_left_channel(20, 10));
	// 今のチャンネルの切断は、本当の切断
	assert!(!is_left_channel(20, 20));
	// 今のチャンネルが分からなければ、本当の切断として扱う
	assert!(!is_left_channel(0, 10));
}

/// 利用者が Bot を別のチャンネルへ移したとき、Songbird の Call がもう移動先に居れば、
/// セッションの今のチャンネルが古いままでも、前のチャンネルの終わりとみなすこと。
#[test]
fn disconnect_after_user_move_is_left_channel() {
	// Call は移動先 (30) に居て、切断の報告は前のチャンネル (20)。セッションはまだ 20 のまま
	assert!(disconnect_is_left(20, CallChannel::In(30), 20));
	// Call と同じチャンネルの切断は、今の接続の本当の切断 (移動先への接続の失敗を含む)
	assert!(!disconnect_is_left(20, CallChannel::In(30), 30));
	assert!(!disconnect_is_left(30, CallChannel::In(30), 30));
	// Call がどこにも居なければ (追い出された) 本当の切断
	assert!(!disconnect_is_left(30, CallChannel::Left, 20));
	// Call を確かめられなければ、セッションの今のチャンネルで決める
	assert!(disconnect_is_left(30, CallChannel::Unknown, 20));
	assert!(!disconnect_is_left(20, CallChannel::Unknown, 20));
}

/// 参加はできたが、その直後に音声の接続 (ドライバー) の側だけが切れる `CallPort`。
///
/// - 参加 (`join`) は、届かない宛先へドライバーを接続させ、失敗の確定 (Songbird が `DriverDisconnect` を
///   イベントのタスクへ送った後) を待ってから成功を返す。Gateway の側では参加したチャンネルに居る
/// - Discord の音声サーバーは作れないため、本当の参加の代わりに、ドライバーだけの切断を Songbird 自身に起こさせる
struct DriverDropPort {
	call: Arc<Mutex<Call>>,
	channel: ChannelId,
}

impl DriverDropPort {
	/// 再試行 1 回で諦めるドライバーの Call を持つ口を作る。
	fn new(guild: GuildId, channel: ChannelId) -> Self {
		let config = songbird::Config::default().driver_retry(Retry {
			retry_limit: Some(std::num::NonZeroU8::MIN),
			..Retry::default()
		});
		Self {
			call: Arc::new(Mutex::new(Call::standalone_from_config(
				guild,
				Id::<twilight_model::id::marker::UserMarker>::new(BOT_USER),
				config,
			))),
			channel,
		}
	}
}

/// 試験の Bot のユーザー ID。
const BOT_USER: u64 = 99;

#[async_trait]
impl CallPort for DriverDropPort {
	/// 作っておいた Call。
	fn call(&self, _guild: GuildId) -> Arc<Mutex<Call>> {
		Arc::clone(&self.call)
	}

	/// ドライバーを届かない宛先へ接続させ、失敗が確定してから成功を返す。
	async fn join(&self, call: &Arc<Mutex<Call>>, channel: ChannelId) -> Result<(), AudioError> {
		let info = songbird::ConnectionInfo {
			channel_id: channel.into(),
			endpoint: "not a host".to_owned(),
			guild_id: guild(1).into(),
			session_id: "session".to_owned(),
			token: "token".to_owned(),
			user_id: Id::<twilight_model::id::marker::UserMarker>::new(BOT_USER).into(),
		};
		let connecting = call.lock().await.connect(info);
		assert!(connecting.await.is_err(), "届かない宛先への接続は失敗する");
		Ok(())
	}

	/// 何もしない。
	async fn remove(&self, _guild: GuildId) -> Result<(), songbird::error::JoinError> {
		Ok(())
	}

	/// Gateway の側では参加したチャンネルに居る。
	async fn current_channel(&self, _call: &Arc<Mutex<Call>>) -> Option<u64> {
		Some(self.channel.get())
	}

	/// 退出と移動に使う Songbird は無い。
	fn manager(&self) -> Option<Arc<songbird::Songbird>> {
		None
	}
}

/// 参加の完了の直後に、Gateway では同じチャンネルに居たままドライバーの側だけで接続が切れたとき、
/// 切断をアクターへ知らせること (接続のイベントの登録が参加の後だと、その間の切断が届かない)。
#[tokio::test]
async fn driver_drop_right_after_join_is_reported() {
	let channel = ChannelId::new(5);
	let port = Arc::new(DriverDropPort::new(guild(1), channel));
	let backend = SongbirdBackend::with_port(port, factory(""), voice(), SEND_TIMEOUT);
	let (tx, mut rx) = mpsc::channel(16);
	let mut session = backend.connect(guild(1), channel, tx).await.unwrap();
	session.activate();
	let event = tokio::time::timeout(DRIVER_DROP_WAIT, rx.recv()).await;
	assert!(
		matches!(
			event,
			Ok(Some(GuildMessage::Audio(AudioEvent::Disconnected { .. })))
		),
		"切断が届かない: {event:?}"
	);
	session.disconnect().await.unwrap();
}

/// ドライバーの再試行 (既定の待ち) と切断の知らせが届くまでを待つ上限。
const DRIVER_DROP_WAIT: Duration = Duration::from_secs(10);

/// 切断の報告を受けた後に、Call のチャンネルを見た回数と、その間の Gateway の知らせを模した Call の見え方。
///
/// - `changes_after` の時間 (tokio の時計) が過ぎたら `after` を返し、それまでは `before` を返す
struct ScriptedCall {
	started: tokio::time::Instant,
	changes_after: Duration,
	before: CallChannel,
	after: CallChannel,
	observed: std::sync::atomic::AtomicUsize,
}

impl ScriptedCall {
	fn new(changes_after: Duration, before: CallChannel, after: CallChannel) -> Self {
		Self {
			started: tokio::time::Instant::now(),
			changes_after,
			before,
			after,
			observed: std::sync::atomic::AtomicUsize::new(0),
		}
	}

	async fn observe(&self) -> CallChannel {
		self.observed
			.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
		if self.started.elapsed() >= self.changes_after {
			self.after
		} else {
			self.before
		}
	}

	fn observed(&self) -> usize {
		self.observed.load(std::sync::atomic::Ordering::SeqCst)
	}
}

/// 前のチャンネル。セッションと切断の報告のチャンネル
const OLD_CHANNEL: u64 = 20;
/// 利用者が Bot を移した先のチャンネル
const NEW_CHANNEL: u64 = 30;

/// 利用者が Bot を別のチャンネルへ移し、前のチャンネルの接続の終わりが Gateway の VoiceStateUpdate より
/// 先に届いたとき、知らせ (Call のチャンネルの変化) を待って、前のチャンネルの終わりとみなすこと。
#[tokio::test(start_paused = true)]
async fn disconnect_before_gateway_move_is_left_channel() {
	let gateway_delay = MOVE_SETTLE.wait / 3;
	let call = ScriptedCall::new(
		gateway_delay,
		CallChannel::In(OLD_CHANNEL),
		CallChannel::In(NEW_CHANNEL),
	);
	let settled = settle_call_channel(OLD_CHANNEL, MOVE_SETTLE, || call.observe()).await;
	assert_eq!(settled, CallChannel::In(NEW_CHANNEL));
	assert!(
		disconnect_is_left(OLD_CHANNEL, settled, OLD_CHANNEL),
		"移動として扱い、切断にしない"
	);
	assert!(call.observed() > 1, "知らせが届くまで確かめ直した");
}

/// Gateway の知らせで Call がどこにも居なくなった (追い出された) ときは、待つのをやめて本当の切断とすること。
#[tokio::test(start_paused = true)]
async fn disconnect_before_gateway_kick_is_disconnect() {
	let gateway_delay = MOVE_SETTLE.wait / 3;
	let call = ScriptedCall::new(
		gateway_delay,
		CallChannel::In(OLD_CHANNEL),
		CallChannel::Left,
	);
	let started = tokio::time::Instant::now();
	let settled = settle_call_channel(OLD_CHANNEL, MOVE_SETTLE, || call.observe()).await;
	assert_eq!(settled, CallChannel::Left);
	assert!(!disconnect_is_left(OLD_CHANNEL, settled, OLD_CHANNEL));
	assert!(
		started.elapsed() < MOVE_SETTLE.wait,
		"上限まで待たずに決めた"
	);
}

/// Call が同じチャンネルのまま変わらなければ、上限まで待ってから本当の切断とすること。
#[tokio::test(start_paused = true)]
async fn disconnect_without_gateway_change_is_disconnect_after_wait() {
	let call = ScriptedCall::new(
		Duration::MAX,
		CallChannel::In(OLD_CHANNEL),
		CallChannel::In(NEW_CHANNEL),
	);
	let started = tokio::time::Instant::now();
	let settled = settle_call_channel(OLD_CHANNEL, MOVE_SETTLE, || call.observe()).await;
	assert_eq!(settled, CallChannel::In(OLD_CHANNEL));
	assert!(!disconnect_is_left(OLD_CHANNEL, settled, OLD_CHANNEL));
	assert!(started.elapsed() >= MOVE_SETTLE.wait);
}

/// 試験の中で出したログを溜める書き込み先 (`tracing_subscriber` の `MakeWriter`)。
#[derive(Clone, Default)]
struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
	fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
		self.0
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.extend_from_slice(buf);
		Ok(buf.len())
	}

	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

impl CapturedLog {
	/// 溜めたログの文字列。
	fn text(&self) -> String {
		String::from_utf8_lossy(
			&self
				.0
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner),
		)
		.into_owned()
	}
}

/// `settle_call_channel` を、info 以上のログを溜めながら動かし、決めたチャンネルとログを返す。
async fn settle_with_log(call: &ScriptedCall) -> (CallChannel, String) {
	let log = CapturedLog::default();
	let writer = log.clone();
	let subscriber = tracing_subscriber::fmt()
		.with_max_level(tracing::Level::INFO)
		.with_ansi(false)
		.with_writer(move || writer.clone())
		.finish();
	let _guard = tracing::subscriber::set_default(subscriber);
	let settled = settle_call_channel(OLD_CHANNEL, MOVE_SETTLE, || call.observe()).await;
	(settled, log.text())
}

/// 待ったときは、待った時間と結果 (移動・追い出し・上限まで変わらず) を info のログに出すこと
/// (本番で待ちの長さの分布を集めるため)。
#[tokio::test(start_paused = true)]
async fn settle_logs_waited_time_and_outcome() {
	let gateway_delay = MOVE_SETTLE.wait / 3;
	// Call の見え方の時計は作った時から数えるため、場合ごとに作る
	let cases = [
		(
			gateway_delay,
			CallChannel::In(NEW_CHANNEL),
			"outcome=Moved",
			gateway_delay,
		),
		(
			gateway_delay,
			CallChannel::Left,
			"outcome=Kicked",
			gateway_delay,
		),
		(
			Duration::MAX,
			CallChannel::In(NEW_CHANNEL),
			"outcome=Unchanged",
			MOVE_SETTLE.wait,
		),
	];
	for (changes_after, after, outcome, waited) in cases {
		let call = ScriptedCall::new(changes_after, CallChannel::In(OLD_CHANNEL), after);
		let (_, log) = settle_with_log(&call).await;
		let line = log
			.lines()
			.find(|line| line.contains(outcome))
			.unwrap_or_else(|| panic!("{outcome} のログがありません: {log}"));
		assert!(line.contains(" INFO "), "{line}");
		assert!(
			line.contains(&format!("waited_ms={}", waited.as_millis())),
			"{line}"
		);
	}

	// 待たずに決めたときは出さない (切断のログに Call のチャンネルが出るため)
	let call = ScriptedCall::new(
		Duration::MAX,
		CallChannel::In(NEW_CHANNEL),
		CallChannel::In(NEW_CHANNEL),
	);
	let (_, log) = settle_with_log(&call).await;
	assert!(!log.contains("outcome="), "{log}");
}

/// Call がもう別のチャンネルに居る、どこにも居ない、確かめられないときは、待たずに 1 回で決めること。
#[tokio::test(start_paused = true)]
async fn disconnect_settles_at_once_unless_call_is_in_reported_channel() {
	for seen in [
		CallChannel::In(NEW_CHANNEL),
		CallChannel::Left,
		CallChannel::Unknown,
	] {
		let call = ScriptedCall::new(Duration::MAX, seen, seen);
		let settled = settle_call_channel(OLD_CHANNEL, MOVE_SETTLE, || call.observe()).await;
		assert_eq!(settled, seen);
		assert_eq!(call.observed(), 1, "{seen:?}");
	}
}

/// 新しい接続のチャンネルがセッションの今のチャンネルと違えば、外からの移動とみなすこと。
#[test]
fn connect_to_other_channel_is_moved() {
	assert_eq!(moved_channel(20, 30), Some(30));
	assert_eq!(
		moved_channel(30, 30),
		None,
		"?move の後と、同じチャンネルの接続"
	);
	assert_eq!(moved_channel(0, 30), None, "今のチャンネルが分からない");
}

/// 送り口は今のチャンネルと、送らなかった切断の記録を持つこと。記録は 1 回だけ取り出せること。
#[test]
fn event_sink_tracks_channel_and_held_disconnect() {
	let (tx, _rx) = mpsc::channel(4);
	let sink = EventSink::new(guild(1), tx, SEND_TIMEOUT);
	assert_eq!(sink.voice_channel(), 0, "既定は不明");
	sink.set_voice_channel(20);
	assert_eq!(sink.clone().voice_channel(), 20, "複製も同じ状態を指す");
	assert!(!sink.take_held_disconnect());
	sink.hold_disconnect();
	assert!(sink.take_held_disconnect());
	assert!(!sink.take_held_disconnect(), "取り出した後は消える");
}

/// 接続の送り口 (`deferred`) は、アクターがセッションを受け取る (`arm`) まで送らず、受け取った後に順に送ること。
///
/// - 接続のタスクがセッションを渡すより先に届いた切断を、アクターがセッションを持たずに取りこぼさないように
#[tokio::test(flavor = "multi_thread")]
async fn deferred_sink_sends_after_arm_in_order() {
	let (tx, mut rx) = mpsc::channel(4);
	let sink = EventSink::deferred(guild(1), tx, SEND_TIMEOUT);
	sink.emit(AudioEvent::Disconnected {
		reason: DisconnectKind::Lost,
	});
	sink.emit(AudioEvent::Reconnected);
	assert!(
		tokio::time::timeout(QUIET, rx.recv()).await.is_err(),
		"受け取る前は送らない"
	);
	sink.arm();
	sink.emit(AudioEvent::TrackEnded { track: TrackId(3) });
	assert_eq!(
		next_event(&mut rx).await,
		Some(AudioEvent::Disconnected {
			reason: DisconnectKind::Lost,
		})
	);
	assert_eq!(next_event(&mut rx).await, Some(AudioEvent::Reconnected));
	assert_eq!(
		next_event(&mut rx).await,
		Some(AudioEvent::TrackEnded { track: TrackId(3) }),
		"受け取った後のイベントも順に届く"
	);

	// 受け取らなかった (古い接続の) 送り口は、閉じた後も送らない
	let (tx, mut rx) = mpsc::channel(4);
	let stale = EventSink::deferred(guild(1), tx, SEND_TIMEOUT);
	stale.emit(AudioEvent::Reconnected);
	stale.close();
	stale.arm();
	assert!(tokio::time::timeout(QUIET, rx.recv()).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn event_sink_closed_sends_nothing() {
	let (tx, mut rx) = mpsc::channel(4);
	let sink = EventSink::new(guild(1), tx, SEND_TIMEOUT);
	sink.emit(AudioEvent::Reconnected);
	assert_eq!(next_event(&mut rx).await, Some(AudioEvent::Reconnected));
	sink.close();
	assert!(!sink.is_open());
	sink.emit(AudioEvent::Disconnected {
		reason: DisconnectKind::Lost,
	});
	assert!(
		tokio::time::timeout(QUIET, rx.recv()).await.is_err(),
		"閉じた後は送らない"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn event_sink_waits_when_mailbox_full() {
	let (tx, mut rx) = mpsc::channel(1);
	let sink = EventSink::new(guild(1), tx, SEND_TIMEOUT);
	sink.emit(AudioEvent::TrackEnded { track: TrackId(1) });
	sink.emit(AudioEvent::TrackEnded { track: TrackId(2) });
	let mut got = Vec::new();
	for _ in 0..2 {
		got.push(next_event(&mut rx).await);
	}
	got.sort_by_key(|e| match e {
		Some(AudioEvent::TrackEnded { track }) => track.0,
		_ => u64::MAX,
	});
	assert_eq!(
		got,
		vec![
			Some(AudioEvent::TrackEnded { track: TrackId(1) }),
			Some(AudioEvent::TrackEnded { track: TrackId(2) }),
		],
		"満杯でも捨てずに待って送る"
	);
}

/// メールボックスが上限の時間を過ぎても空かないとき、曲の終わりは捨てずに待って送り、開始は捨てること。
///
/// - アクターは 1 つの音声の呼び出しを、送り口の上限より長く待つことがある
/// - 曲の終わりを捨てると、アクターが再生中のまま止まる
#[tokio::test(start_paused = true)]
async fn event_sink_keeps_critical_events_past_timeout() {
	let (tx, mut rx) = mpsc::channel(1);
	tx.try_send(GuildMessage::Audio(AudioEvent::Reconnected))
		.unwrap();
	let sink = EventSink::new(guild(1), tx, SEND_TIMEOUT);
	sink.emit(AudioEvent::TrackStarted { track: TrackId(1) });
	sink.emit(AudioEvent::TrackEnded { track: TrackId(1) });
	// 上限を何度も過ぎるまで受け取らない (止めた時計はこの間に進む)
	tokio::time::sleep(SEND_TIMEOUT * 4).await;

	assert_eq!(next_event(&mut rx).await, Some(AudioEvent::Reconnected));
	assert_eq!(
		next_event(&mut rx).await,
		Some(AudioEvent::TrackEnded { track: TrackId(1) }),
		"曲の終わりは上限を過ぎても捨てない"
	);
	assert!(
		tokio::time::timeout(QUIET, rx.recv()).await.is_err(),
		"開始は上限を過ぎたら捨てる"
	);
}

#[test]
fn critical_events_are_kept() {
	assert!(must_deliver(&AudioEvent::TrackEnded { track: TrackId(1) }));
	assert!(must_deliver(&AudioEvent::TrackFailed {
		track: TrackId(1),
		error: AudioError::Failed("x".to_string()),
	}));
	assert!(must_deliver(&AudioEvent::Disconnected {
		reason: DisconnectKind::Lost,
	}));
	assert!(!must_deliver(&AudioEvent::TrackStarted {
		track: TrackId(1)
	}));
	assert!(!must_deliver(&AudioEvent::Reconnected));
}

/// メールボックスが満杯になった後も、イベントが `emit` の順に届くこと。
///
/// - 満杯の間のイベントを別々のタスクで送ると、タスクの実行順で追い越しが起きる
/// - 受け取りで空きができた直後の `emit` も、待っている前のイベントを追い越さない
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_sink_keeps_order_when_mailbox_full() {
	const COUNT: u64 = 50;
	let (tx, mut rx) = mpsc::channel(1);
	let sink = EventSink::new(guild(1), tx, SEND_TIMEOUT);
	for id in 1..=COUNT / 2 {
		sink.emit(AudioEvent::TrackEnded { track: TrackId(id) });
	}
	let mut got = Vec::new();
	for id in COUNT / 2 + 1..=COUNT {
		got.push(next_event(&mut rx).await);
		sink.emit(AudioEvent::TrackEnded { track: TrackId(id) });
	}
	while got.len() < COUNT as usize {
		got.push(next_event(&mut rx).await);
	}
	let expected: Vec<_> = (1..=COUNT)
		.map(|id| Some(AudioEvent::TrackEnded { track: TrackId(id) }))
		.collect();
	assert_eq!(got, expected, "届く順序が送った順と違う");
	assert!(
		tokio::time::timeout(QUIET, rx.recv()).await.is_err(),
		"余分なイベントが届いた"
	);
}

/// 位置の問い合わせで曲が終わっているのを 2 回続けて見たら、終わりのイベントを 1 回だけ通すこと。
///
/// - 曲のハンドラが消えて終わりのイベントが届かないとき、アクターが再生中のまま止まらないように
/// - 1 回目は終わりのイベントが向かっている途中のことがあるため通さない
/// - ハンドラが後から終わりを受けても、2 回目は通さない
#[test]
fn observed_done_finishes_once_when_end_event_missing() {
	let gate = TrackGate::new(TrackId(21), Some(ChunkFailure::default()));
	assert_eq!(gate.observe_done(None), None, "1 回目は覚えるだけ");
	assert_eq!(
		gate.observe_done(None),
		Some(AudioEvent::TrackEnded { track: TrackId(21) })
	);
	assert_eq!(gate.observe_done(None), None);
	assert_eq!(gate.finish(None), None, "ハンドラの終わりは通さない");

	// 状態が失敗なら TrackFailed
	let gate = TrackGate::new(TrackId(22), None);
	gate.observe_done(Some("parsing failed"));
	assert!(matches!(
		gate.observe_done(Some("parsing failed")),
		Some(AudioEvent::TrackFailed {
			track: TrackId(22),
			..
		})
	));

	// 終わりのイベントが先に届いていれば、何も通さない
	let gate = TrackGate::new(TrackId(23), None);
	assert!(gate.finish(None).is_some());
	assert_eq!(gate.observe_done(None), None);
	assert_eq!(gate.observe_done(None), None);
}

/// 止めた曲は、Songbird が失敗を報告しても `TrackEnded` で終わること。
///
/// - 止めるときに取得を取り消すため、入力が読めなくなったことを Songbird が失敗と報告しうる
/// - 止める前に入力の失敗が記録されていれば `TrackFailed` のまま
#[test]
fn stopped_gate_ignores_play_error() {
	let gate = TrackGate::new(TrackId(11), Some(ChunkFailure::default()));
	gate.mark_stopped();
	assert_eq!(
		gate.finish(Some("parsing failed")),
		Some(AudioEvent::TrackEnded { track: TrackId(11) })
	);

	let failure = ChunkFailure::default();
	failure.record_for_test(ChunkError::Status(404));
	let gate = TrackGate::new(TrackId(12), Some(failure));
	gate.mark_stopped();
	assert!(matches!(
		gate.finish(Some("parsing failed")),
		Some(AudioEvent::TrackFailed {
			track: TrackId(12),
			..
		})
	));
}

/// シークは完了を待たずに、移る先の位置を返すこと。
///
/// - 入力の取得 (応答しない取得先) を待つと、呼び出しの上限を超えて切断として扱われる
#[tokio::test(flavor = "multi_thread")]
async fn seek_returns_without_waiting_for_fetch() {
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	let (tx, _rx) = mpsc::channel(16);
	let call = Arc::new(Mutex::new(Call::standalone(
		guild(3),
		Id::<twilight_model::id::marker::UserMarker>::new(99),
	)));
	let mut session = session_from_call(
		guild(3),
		call,
		None,
		inputs,
		voice(),
		Arc::new(AtomicU64::new(1)),
		tx,
		SEND_TIMEOUT,
	);
	session
		.play(request(Some(resolved("http://127.0.0.1:9/never")), false))
		.await
		.unwrap();
	let target = Duration::from_secs(90);
	let moved = tokio::time::timeout(Duration::from_secs(2), session.seek(target))
		.await
		.expect("シークの完了を待った")
		.unwrap();
	assert_eq!(moved, target);
	session.disconnect().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn track_ids_unique_across_sessions() {
	let track_ids = Arc::new(AtomicU64::new(1));
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	let (tx, _rx) = mpsc::channel(16);
	let mut ids = Vec::new();
	for g in [1u64, 2] {
		let call = Arc::new(Mutex::new(Call::standalone(
			guild(g),
			Id::<twilight_model::id::marker::UserMarker>::new(99),
		)));
		let mut session = session_from_call(
			guild(g),
			call,
			None,
			Arc::clone(&inputs),
			voice(),
			Arc::clone(&track_ids),
			tx.clone(),
			SEND_TIMEOUT,
		);
		for _ in 0..2 {
			let stream = resolved("http://127.0.0.1:9/never");
			ids.push(session.play(request(Some(stream), false)).await.unwrap());
		}
		session.disconnect().await.unwrap();
	}
	let mut unique = ids.clone();
	unique.sort_by_key(|t| t.0);
	unique.dedup();
	assert_eq!(unique.len(), ids.len(), "払い出しが重ならない: {ids:?}");
}

#[test]
fn factory_pipe_uses_watch_url() {
	let dir = tempfile::tempdir().unwrap();
	let bytes = wav::sine_wav(0.2);
	std::fs::write(dir.path().join(format!("{VIDEO_ID}.wav")), &bytes).unwrap();
	let encoded: String =
		url::form_urlencoded::byte_serialize(dir.path().to_string_lossy().as_bytes()).collect();
	let inputs = factory(&format!(
		"http://fixture.invalid/?file={encoded}/{{id}}.wav"
	));
	let built = inputs.build(&request(None, true)).unwrap();
	assert!(
		matches!(built.cancel, InputCancel::Pipe(_)),
		"PipeInput の取り消しの口であること"
	);
	let failure = built.failure;
	let Input::Live(LiveInput::Raw(mut stream), None) = built.input else {
		panic!("Live(Raw) の入力であること");
	};
	let mut out = Vec::new();
	stream.input.read_to_end(&mut out).unwrap();
	assert_eq!(out, bytes);
	assert!(
		failure.get().is_none(),
		"正常に終わった子は失敗として記録しない"
	);
}

/// URL の問い合わせの値にするため、パスを符号化する。
fn encode_path(path: &Path) -> String {
	url::form_urlencoded::byte_serialize(path.to_string_lossy().as_bytes()).collect()
}

/// `use_pipe` の要求で入力を作って最後まで読み、出力と、偽 yt-dlp が記録した `--` より前の引数を返す。
fn run_pipe(inputs: &InputFactory, key: TrackKey, args_path: &Path) -> (Vec<u8>, Vec<String>) {
	let built = inputs
		.build(&PlayRequest {
			key,
			use_pipe: true,
			..request(None, false)
		})
		.unwrap();
	assert!(matches!(built.cancel, InputCancel::Pipe(_)));
	let failure = built.failure;
	let Input::Live(LiveInput::Raw(mut stream), None) = built.input else {
		panic!("Live(Raw) の入力であること");
	};
	let mut out = Vec::new();
	stream.input.read_to_end(&mut out).unwrap();
	assert!(failure.get().is_none(), "{:?}", failure.get());
	let args = std::fs::read_to_string(args_path)
		.unwrap()
		.lines()
		.map(str::to_owned)
		.collect();
	(out, args)
}

/// SoundCloud の曲の PipeInput は、識別子の URL そのものを yt-dlp に渡し、Cookie の指定を付けないこと。
/// YouTube と Bandcamp の曲は、今までどおり Cookie の指定を付けること。
#[test]
fn factory_pipe_omits_cookies_only_for_soundcloud() {
	let dir = tempfile::tempdir().unwrap();
	let bytes = wav::sine_wav(0.2);
	let wav_path = dir.path().join("a.wav");
	std::fs::write(&wav_path, &bytes).unwrap();
	let args_path = dir.path().join("args.txt");
	let query = format!(
		"file={}&args={}",
		encode_path(&wav_path),
		encode_path(&args_path)
	);
	// 偽 yt-dlp が記録するのは、スクリプトのパスの後から `--` の前までの引数
	let with_cookies: Vec<String> = TEST_COOKIE_ARGS.iter().map(|s| (*s).to_owned()).collect();
	let inputs = factory(&format!("http://fixture.invalid/?{query}&v={{id}}"));

	let soundcloud = TrackKey(format!("https://soundcloud.com/artist/track?{query}"));
	assert_eq!(soundcloud.kind(), TrackKind::SoundCloud, "試験の前提");
	let (out, args) = run_pipe(&inputs, soundcloud, &args_path);
	// watch_url を使っていれば v= の付いた URL になるが、中身はどちらも同じため、Cookie の有無で見分ける
	assert_eq!(out, bytes);
	assert!(args.is_empty(), "Cookie を付けない: {args:?}");

	let (out, args) = run_pipe(&inputs, TrackKey(VIDEO_ID.to_owned()), &args_path);
	assert_eq!(out, bytes);
	assert_eq!(args, with_cookies, "YouTube は Cookie を付ける");

	let bandcamp = TrackKey(format!("https://a.bandcamp.com/track/s?{query}"));
	assert_eq!(bandcamp.kind(), TrackKind::Bandcamp, "試験の前提");
	let (out, args) = run_pipe(&inputs, bandcamp, &args_path);
	assert_eq!(out, bytes);
	assert_eq!(args, with_cookies, "Bandcamp は Cookie を付ける");
}

/// SoundCloud の曲の PipeInput は、`watch_url` ではなく識別子の URL そのものを yt-dlp に渡すこと。
#[test]
fn factory_pipe_uses_soundcloud_key_url() {
	let dir = tempfile::tempdir().unwrap();
	let bytes = wav::sine_wav(0.2);
	std::fs::write(dir.path().join("sc.wav"), &bytes).unwrap();
	let args_path = dir.path().join("args.txt");
	let key = TrackKey(format!(
		"https://soundcloud.com/artist/track?file={}/sc.wav&args={}",
		encode_path(dir.path()),
		encode_path(&args_path)
	));
	// watch_url を使うと file の無い URL になり、偽 yt-dlp は失敗する
	let inputs = factory("http://fixture.invalid/?id={id}");
	let (out, _) = run_pipe(&inputs, key, &args_path);
	assert_eq!(out, bytes);
}

/// 試験のニコニコ動画の曲の識別子。
const NICO_KEY: &str = "https://www.nicovideo.jp/watch/sm1405937";

/// ニコニコ動画の曲の PipeInput は、識別子の URL そのものを渡し、Cookie の指定を YouTube と同じに残すこと。
/// SoundCloud の曲は今までどおり Cookie の指定を外し、YouTube は `watch_url` を使うこと。
///
/// - ニコニコ動画の識別子は問い合わせを持てない (持つと別の種類になる) ため、偽 yt-dlp を起動せず、
///   起動の方法と URL を決める `pipe_target` で確かめる
#[test]
fn niconico_pipe_keeps_cookies() {
	let with_cookies: Vec<String> = TEST_COOKIE_ARGS.iter().map(|s| (*s).to_owned()).collect();
	let inputs = factory("https://www.youtube.com/watch?v={id}");

	let niconico = TrackKey(NICO_KEY.to_owned());
	assert_eq!(niconico.kind(), TrackKind::Niconico, "試験の前提");
	let (spec, url) = inputs.pipe_target(&niconico);
	assert_eq!(url, NICO_KEY, "識別子の URL そのもの");
	assert_eq!(spec.cookie_args, with_cookies, "Cookie を付ける");

	let soundcloud = TrackKey("https://soundcloud.com/artist/track".to_owned());
	let (spec, url) = inputs.pipe_target(&soundcloud);
	assert_eq!(url, soundcloud.0);
	assert!(
		spec.cookie_args.is_empty(),
		"SoundCloud は Cookie を付けない"
	);

	let (spec, url) = inputs.pipe_target(&TrackKey(VIDEO_ID.to_owned()));
	assert_eq!(url, format!("https://www.youtube.com/watch?v={VIDEO_ID}"));
	assert_eq!(spec.cookie_args, with_cookies);
}

/// PipeInput の子が異常終了したら、標準出力の終わりで失敗を記録し、曲の終わりを `TrackFailed` にすること。
#[test]
fn factory_pipe_records_child_failure() {
	let dir = tempfile::tempdir().unwrap();
	let encoded: String =
		url::form_urlencoded::byte_serialize(dir.path().to_string_lossy().as_bytes()).collect();
	// 存在しないファイルを指す。偽 yt-dlp は何も書かずに終了コード 1 で終わる
	let inputs = factory(&format!(
		"http://fixture.invalid/?file={encoded}/missing-{{id}}.wav"
	));
	let built = inputs.build(&request(None, true)).unwrap();
	let failure = built.failure;
	let Input::Live(LiveInput::Raw(mut stream), None) = built.input else {
		panic!("Live(Raw) の入力であること");
	};
	let mut out = Vec::new();
	stream.input.read_to_end(&mut out).unwrap();
	assert!(out.is_empty());
	// 子の終了コードの確定は別スレッドが行う。曲の終わりのハンドラと同じく確定を待ってから読む
	tokio::runtime::Builder::new_current_thread()
		.enable_time()
		.build()
		.unwrap()
		.block_on(failure.wait_settled());
	assert!(
		matches!(failure.get().as_deref(), Some(ChunkError::Pipe(_))),
		"異常終了が記録されていない: {:?}",
		failure.get()
	);
	assert!(matches!(
		ended_event(TrackId(9), Some(&failure)),
		AudioEvent::TrackFailed {
			track: TrackId(9),
			..
		}
	));
}

#[test]
fn factory_chunked_returns_failure() {
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	let built = inputs
		.build(&request(Some(resolved("http://127.0.0.1:9/a")), false))
		.unwrap();
	assert!(matches!(built.input, Input::Lazy(_)));
	assert!(built.failure.get().is_none());
	let cancel = built.cancel;
	assert!(
		matches!(cancel, InputCancel::Chunk(_)),
		"ChunkedRequest の取り消しの口であること"
	);
	assert!(!cancel.is_cancelled());
}

#[test]
fn factory_without_stream_fails() {
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	assert!(matches!(
		inputs.build(&request(None, false)),
		Err(AudioError::Failed(_))
	));
}

/// 音声らしい先頭 (ID3) を持つ試験データ。
fn audio_data(len: usize) -> Vec<u8> {
	let mut data = vec![0u8; len];
	data[..3].copy_from_slice(b"ID3");
	data
}

/// 指定の識別子と URL の解決結果を持つ再生の要求。
fn keyed_request(key: TrackKey, url: String, use_pipe: bool) -> PlayRequest {
	PlayRequest {
		stream: Some(ResolvedStream {
			key: key.clone(),
			url,
			format_id: "direct".to_owned(),
			..resolved("")
		}),
		key,
		use_pipe,
		..request(None, false)
	}
}

/// 入力を作り、先頭の数バイトを読む (最初の取得を起こす)。
async fn read_head(inputs: &InputFactory, request: &PlayRequest) -> Vec<u8> {
	read_built_head(inputs.build(request).unwrap()).await
}

/// 作った入力の先頭の数バイトを読む (最初の取得を起こす)。
async fn read_built_head(built: BuiltInput) -> Vec<u8> {
	let Input::Lazy(mut compose) = built.input else {
		panic!("Lazy の入力であること");
	};
	let mut audio = compose.create_async().await.unwrap();
	tokio::task::spawn_blocking(move || {
		let mut head = vec![0u8; 3];
		audio.input.read_exact(&mut head).unwrap();
		head
	})
	.await
	.unwrap()
}

/// 接続の待ちの間に YouTube の曲の最初のチャンクを取り始めて預け、入力の最初の取得が要求の代わりにそれを使うこと。
#[tokio::test(flavor = "multi_thread")]
async fn warmed_first_chunk_is_used_by_input() {
	let server = RangeServer::start(audio_data(1024)).await;
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	let first_chunks = Arc::new(FirstChunks::default());
	let stream = resolved(&server.url("/a"));
	inputs.warm_up(&stream, &first_chunks);
	assert_eq!(first_chunks.len(), 1, "預けていない");
	// 温めが重なっても、取り始めた取得を捨てて取り直さない (下で要求が 1 回だけのことを確かめる)
	inputs.warm_up(&stream, &first_chunks);
	assert_eq!(first_chunks.len(), 1);
	// 全長 (1024) が読み手の待つ取得の大きさより小さいため、範囲は全体
	let fetched = wait_until_async(|| server.ranges() == vec![(0, 1023)]).await;
	assert!(
		fetched,
		"最初のチャンクを取っていない: {:?}",
		server.ranges()
	);
	let built = inputs
		.build_warmed(&request(Some(stream), false), Some(&first_chunks))
		.unwrap();
	assert!(first_chunks.is_empty(), "預けを取り出していない");
	let head = read_built_head(built).await;
	assert_eq!(head, b"ID3");
	assert_eq!(server.ranges(), vec![(0, 1023)], "同じ範囲を重ねて要求した");
}

/// `ChunkedRequest` で流さない曲と、まだ使えない URL の曲は、最初のチャンクを取らないこと。
#[tokio::test]
async fn warm_up_skips_tracks_not_streamed_by_chunks() {
	let server = RangeServer::start(audio_data(1024)).await;
	let inputs = factory("https://www.youtube.com/watch?v={id}");
	let first_chunks = Arc::new(FirstChunks::default());
	let direct = ResolvedStream {
		key: TrackKey(server.url("/a.mp3")),
		..resolved(&server.url("/a.mp3"))
	};
	let piped = ResolvedStream {
		protocol: "m3u8_native".to_owned(),
		..resolved(&server.url("/b"))
	};
	let not_yet = ResolvedStream {
		available_at: Some(i64::MAX / 1000),
		..resolved(&server.url("/c"))
	};
	for stream in [direct, piped, not_yet] {
		inputs.warm_up(&stream, &first_chunks);
	}
	// 取るかどうかは呼び出しの中で決まり、取るときはその場で預ける
	assert!(first_chunks.is_empty(), "取らない曲を預けた");
}

/// 条件が成り立つまで最大 3 秒待つ。
async fn wait_until_async(mut condition: impl FnMut() -> bool) -> bool {
	let began = std::time::Instant::now();
	while began.elapsed() < Duration::from_secs(3) {
		if condition() {
			return true;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	condition()
}

/// 直リンクと添付の曲は LAN を断る Client で取得し、YouTube の曲は今の Client で取得すること。
///
/// - 今の Client はすべての要求を別のサーバー (`plain_side`) へ代理で送る。届いた側で、どちらの Client かを見分ける
#[tokio::test(flavor = "multi_thread")]
async fn direct_tracks_use_the_guarded_client() {
	let guarded_side = RangeServer::start(audio_data(1024)).await;
	let plain_side = RangeServer::start(audio_data(1024)).await;
	let _ = rustls::crypto::ring::default_provider().install_default();
	let plain = reqwest::Client::builder()
		.proxy(reqwest::Proxy::http(plain_side.url("/")).unwrap())
		.build()
		.unwrap();
	let inputs = factory_with(
		plain,
		loopback_guarded(),
		"https://www.youtube.com/watch?v={id}",
	);

	let direct = TrackKey(guarded_side.url("/a.mp3"));
	let head = read_head(
		&inputs,
		&keyed_request(direct.clone(), direct.0.clone(), false),
	)
	.await;
	assert_eq!(head, b"ID3");
	assert!(
		!guarded_side.requests().is_empty(),
		"直リンクは直接取りに行く"
	);
	assert!(plain_side.requests().is_empty(), "今の Client を使わない");

	let attachment = TrackKey::attachment(Id::new(1), Id::new(2), Id::new(3));
	let before = guarded_side.requests().len();
	read_head(
		&inputs,
		&keyed_request(attachment, guarded_side.url("/b.mp3"), false),
	)
	.await;
	assert!(
		guarded_side.requests().len() > before,
		"添付も守りの Client で取る"
	);
	assert!(plain_side.requests().is_empty());

	// YouTube の曲は今の Client (代理を通す側) で取る
	let youtube = TrackKey(VIDEO_ID.to_owned());
	let before = guarded_side.requests().len();
	read_head(
		&inputs,
		&keyed_request(youtube, guarded_side.url("/c"), false),
	)
	.await;
	assert!(
		!plain_side.requests().is_empty(),
		"YouTube は今の Client で取る"
	);
	assert_eq!(guarded_side.requests().len(), before);
}

/// LAN などのアドレスの直書きの直リンク・添付は、入力を作る前に断り、要求を送らないこと。
/// 直リンク・添付の PipeInput も作らない。
#[tokio::test]
async fn direct_tracks_to_blocked_addresses_are_refused_without_request() {
	let server = RangeServer::start(audio_data(1024)).await;
	let _ = rustls::crypto::ring::default_provider().install_default();
	let production = guarded_client(AddressFilter::production(), 5).unwrap();
	let inputs = factory_with(
		http_client::new_client(),
		production,
		"https://www.youtube.com/watch?v={id}",
	);
	let lan = "http://192.168.0.10/a.mp3?sig=secret".to_owned();
	let attachment = TrackKey::attachment(Id::new(1), Id::new(2), Id::new(3));
	let cases = [
		keyed_request(TrackKey(server.url("/a.mp3")), server.url("/a.mp3"), false),
		keyed_request(TrackKey(lan.clone()), lan.clone(), false),
		keyed_request(attachment.clone(), server.url("/b.mp3"), false),
		keyed_request(TrackKey(lan.clone()), lan.clone(), true),
		keyed_request(attachment, server.url("/b.mp3"), true),
	];
	for request in &cases {
		match inputs.build(request) {
			Err(AudioError::Failed(message)) => {
				assert!(
					!message.contains("sig=secret"),
					"URL を文言に入れない: {message}"
				);
				assert!(
					!message.contains("127.0.0.1"),
					"URL を文言に入れない: {message}"
				);
			}
			Err(other) => panic!("Failed であること: {other:?}"),
			Ok(_) => panic!("断ること: {}", request.key.0),
		}
	}
	tokio::time::sleep(QUIET).await;
	assert!(server.requests().is_empty(), "要求を送らない");
}

/// 目録を持つ解決結果からは HlsRequest を作り、SoundCloud 用の Client で試験の配信から最初のパケットを読めること。
///
/// - YouTube 用の Client はすべての要求を別のサーバーへ代理で送る。そちらに要求が届かないことで、使い分けを確かめる
/// - symphonia は同期で読むため、多重スレッドの実行器で `block_in_place` の中で読む
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_factory_builds_hls_request() {
	let (server, index) = hls_input_support::fixture_index().await;
	let plain_side = RangeServer::start(audio_data(1024)).await;
	let plain = reqwest::Client::builder()
		.proxy(reqwest::Proxy::http(plain_side.url("/")).unwrap())
		.build()
		.unwrap();
	let inputs = factory_parts(
		plain,
		loopback_guarded(),
		hls_input_support::client(),
		hls_input_support::hls_config(&server),
		"https://www.youtube.com/watch?v={id}",
	);
	let mut stream = hls_server::soundcloud_stream(server.playlist_url().as_str());
	stream.hls = Some(index);
	let request = PlayRequest {
		key: stream.key.clone(),
		stream: Some(stream),
		..request(None, false)
	};

	let built = inputs.build(&request).unwrap();
	assert!(matches!(built.cancel, InputCancel::Chunk(_)));
	let failure = built.failure;
	let Input::Lazy(mut compose) = built.input else {
		panic!("Lazy の入力であること");
	};
	let audio = compose.create_async().await.unwrap();
	tokio::task::block_in_place(|| {
		let (mut format, _) = hls_input_support::probe(audio.input);
		let packet = hls_input_support::decode_one_packet(&mut format);
		assert!(!packet.data.is_empty());
	});
	assert!(failure.get().is_none());
	assert!(
		server
			.requests()
			.iter()
			.any(|r| r.path == server.segment_path(0)),
		"断片の中身を試験の配信から取る"
	);
	assert!(
		plain_side.requests().is_empty(),
		"YouTube 用の Client を使わない"
	);
}

/// 目録を持つ曲の入力を作り、中身の先頭 (見出しの直後) を読めたかを返す。
///
/// - 解決結果の識別子は `key` に替える (入力の層は識別子の種類で取り直しの設定を選ぶ)
/// - 読み取りの失敗 (許可の外のホスト) は false。symphonia を通さず、同期の読み取りを `block_in_place` の中で行う
async fn reads_hls_content(
	inputs: &InputFactory,
	key: &TrackKey,
	server: &hls_server::HlsServer,
	index: &Arc<watapachi_bot::audio::hls::HlsIndex>,
) -> bool {
	let mut stream = hls_server::soundcloud_stream(server.playlist_url().as_str());
	stream.key = key.clone();
	stream.hls = Some(Arc::clone(index));
	let request = PlayRequest {
		key: key.clone(),
		stream: Some(stream),
		..request(None, false)
	};
	let built = inputs.build(&request).unwrap();
	let Input::Lazy(mut compose) = built.input else {
		panic!("Lazy の入力であること");
	};
	let audio = compose.create_async().await.unwrap();
	let head_len = index.head().len() as u64;
	tokio::task::block_in_place(move || {
		use std::io::{Seek, SeekFrom};
		let mut input = audio.input;
		let mut out = [0u8; 16];
		input.seek(SeekFrom::Start(head_len)).is_ok() && input.read_exact(&mut out).is_ok()
	})
}

/// 目録を持つ曲の `HlsRequest` は、ニコニコ動画の曲なら `[niconico]` の、SoundCloud の曲なら `[soundcloud]` の
/// 許可のホストで断片を取ること。
///
/// - 片方だけが試験の配信を許す設定で、許す側の種類の曲は読め、許さない側の種類の曲は断片の要求を送らない
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn niconico_input_uses_niconico_hosts() {
	let (server, index) = hls_input_support::fixture_index().await;
	let allow = hls_input_support::hls_config(&server);
	let deny = default_soundcloud_hls();
	let base = || {
		factory_parts(
			http_client::new_client(),
			loopback_guarded(),
			hls_input_support::client(),
			deny.clone(),
			"https://www.youtube.com/watch?v={id}",
		)
	};
	let niconico = TrackKey(NICO_KEY.to_owned());
	let soundcloud = TrackKey(hls_server::TEST_TRACK.to_owned());
	assert_eq!(soundcloud.kind(), TrackKind::SoundCloud, "試験の前提");
	let segment_requests = || {
		server
			.requests()
			.iter()
			.filter(|r| r.path == server.segment_path(0))
			.count()
	};

	let niconico_only = InputFactory {
		hls_niconico: allow.clone(),
		..base()
	};
	assert!(reads_hls_content(&niconico_only, &niconico, &server, &index).await);
	let before = segment_requests();
	assert!(before > 0, "ニコニコ動画の曲は試験の配信から取る");
	assert!(!reads_hls_content(&niconico_only, &soundcloud, &server, &index).await);
	assert_eq!(
		segment_requests(),
		before,
		"SoundCloud の曲は要求を送らない"
	);

	let soundcloud_only = InputFactory {
		hls_soundcloud: allow,
		..base()
	};
	assert!(reads_hls_content(&soundcloud_only, &soundcloud, &server, &index).await);
	let before = segment_requests();
	assert!(!reads_hls_content(&soundcloud_only, &niconico, &server, &index).await);
	assert_eq!(
		segment_requests(),
		before,
		"ニコニコ動画の曲は要求を送らない"
	);
}

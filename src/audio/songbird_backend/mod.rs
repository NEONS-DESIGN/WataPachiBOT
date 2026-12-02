//! Songbird による `AudioBackend` の実装。
//!
//! - 接続は `CallPort` (本番は `Songbird`) で Call を得て、接続のイベントを登録してから参加する。
//!   `VoiceSession` の操作は `Call` と `TrackHandle` へ委ねる
//! - 入力は `InputFactory` が作る。通常は `ChunkedRequest`、断片の目録を持つ SoundCloud とニコニコ動画の曲は
//!   `HlsRequest`、`use_pipe` なら `PipeInput`
//! - 添付と直リンクの曲は、LAN などのアドレスを断る Client (`GuardedClient`) で取得し、PipeInput にしない
//! - 接続を待つ間 (`warm_up`) に YouTube の曲の最初のチャンクを取り始めて預け (`FirstChunks`)、
//!   接続の後に作る入力の最初の取得がそれを使う
//! - Songbird の呼び出しはすべて `tokio::time::timeout` で包み、超えたら `AudioError::Timeout` を返す。
//!   上限は `VoiceLimits` (アクターの外側の上限と同じ出どころ) の `call` と `join` を使う
//!
//! イベントの契約 (`AudioEvent` の doc) の守り方:
//! - `TrackId` はバックエンド全体の `AtomicU64` から払い出す。接続をまたいでも重複しない
//! - セッションごとに「開いている」印 (`EventSink`) を持ち、ハンドラは印を見てから送る。
//!   `disconnect` と破棄は最初に印を閉じるため、自分の切断の `Disconnected` も、古いセッションの曲の
//!   イベントもアクターへ届かない
//! - 曲ごとに `TrackGate` を持ち、開始は最初の 1 回、終わり (`TrackEnded` / `TrackFailed`) も 1 回だけ送る
//! - 曲のハンドラが消えて終わりのイベントが届かない曲は、位置の問い合わせ (`position`) で終わっているのを
//!   見つけて終わりを送る (アクターが再生中のまま止まらないように)
//! - 送信はその場の `try_send` で行い、メールボックスが満杯のときはセッションごとの待ち行列に積んで
//!   `tokio::spawn` した先で上限時間付きで送る。待ち行列がある間の後続も積むため、届く順序は送った順のまま。
//!   曲の終わり・切断・外からの移動は上限を過ぎても捨てずに待つ。捨てたイベントは種類と曲をログに残す
//! - 曲を止める・捨てるときは、入力の取得を取り消す (`ChunkedRequest` は `ChunkCancel`、PipeInput は
//!   `PipeCancel` で子のツリーを終わらせる)。ミキサーは入力を同期で読むため、取得の待ち (再試行、
//!   `available_at`、取り直し、yt-dlp の詰まり) に入ったままだと止める命令も処理できない
//! - 入力の読み取りを `ReadActivity` で見張る。ミキサーが取得の待ちで止まっている間の位置の問い合わせは、
//!   時間切れ (切断として回復する) にせず `Failed` で返す (呼び出し元は経過時間からの見積もりを使う)
//! - PipeInput の起動 (子の起動、Job への登録) は同期の処理のため `spawn_blocking` で行う
//!
//! 注意:
//! - Songbird の `TrackEvent::Play` は曲の最初の開始では発火しない (一時停止からの再開だけ)。
//!   そのため `TrackEvent::Playable` を受けたときに再生中の状態なら、それを開始として扱う
//! - 接続の無いミキサーは曲を読み進めず、`TrackEvent` も発火しない。一方で `get_info` の位置は
//!   20ms ごとの Tick で進み続ける (発見 K)。`position` は切断中に実際の再生位置より先へ進みうる
//! - `Call::leave` はドライバーのトラックを止めない (発見 J)。退出の前に `Call::stop` を呼ぶ
//!
//! 呼び出し方:
//! ```ignore
//! let backend = SongbirdBackend::new(manager, inputs, config.voice.clone(), send_timeout);
//! let mut session = backend.connect(guild, channel, events_tx).await?;
//! let track = session.play(request).await?;
//! session.disconnect().await?;
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use reqwest::Url;
use songbird::events::{CoreEvent, Event, EventContext, EventData, EventHandler, TrackEvent};
use songbird::input::Input;
use songbird::tracks::{ControlError, PlayMode, Track, TrackHandle, TrackState};
use songbird::{Call, Songbird};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};
use tokio::time::timeout;

use crate::audio::backend::{
	AudioBackend, AudioError, AudioEvent, DisconnectKind, PlayRequest, TrackId, VoiceHealth,
	VoiceSession,
};
use crate::audio::chunked::{ChunkCancel, ChunkConfig, ChunkFailure, ChunkedRequest, UrlRefresher};
use crate::audio::first_chunk::{FirstChunk, FirstChunks};
use crate::audio::hls::{HlsIndex, HlsRefreshConfig, HlsRequest};
use crate::audio::limits::VoiceLimits;
use crate::audio::pipe::{PipeCancel, PipeInput, PipeSpec};
use crate::audio::watch::ReadActivity;
use crate::config::VoiceConfig;
use crate::db::now_secs;
use crate::domain::{ChannelId, GuildId, ResolvedStream, TrackKey, TrackKind};
use crate::guild::message::GuildMessage;
use crate::net::guard::GuardedClient;
use crate::platform::job::Job;

mod events;
mod gate;
mod leave;
mod port;

pub use port::{CallPort, SongbirdPort};

pub use leave::{LeaveWait, LeaveWatch};

pub use events::{
	disconnect_is_left, disconnect_kind, ended_event, is_left_channel, moved_channel, must_deliver,
	settle_call_channel, CallChannel, EventSink, SettleLimits, MOVE_SETTLE,
};
pub use gate::{effective_position, track_start_ready, TrackGate};

/// `watch_url` の中で動画 ID に置き換える部分。
const VIDEO_ID_PLACEHOLDER: &str = "{id}";
/// `TrackId` の払い出しの最初の値。
const FIRST_TRACK_ID: u64 = 1;
/// Songbird が失敗の中身を伝えなかったときの `TrackFailed` の文言。
const UNKNOWN_PLAY_ERROR: &str = "曲の再生でエラーが起きました";
/// 位置の問い合わせで、入力の 1 回の読み取りがこれより長く続いていたら、取得の待ちで止まっているとみなす。
/// 通常の読み取りはバッファから写すだけで一瞬で終わる。設定項目に無いため固定値にする。
const INPUT_STALL_GRACE: Duration = Duration::from_millis(500);
/// 添付と直リンクの曲に PipeInput を求められたときの `AudioError::Failed` の文言。
const MSG_NO_PIPE_FOR_DIRECT: &str = "添付と音声ファイルの URL は PipeInput で再生しません";
/// 添付と直リンクの曲の URL が URL として読めないときの文言。
const MSG_INVALID_STREAM_URL: &str = "音声ファイルの URL を読めません";
/// 添付と直リンクの曲の URL が守りの確認を通らないときの文言 (URL は入れない)。
const MSG_BLOCKED_STREAM_URL: &str = "音声ファイルの URL へは接続しません";

/// 入力の取得の取り消しの口。
#[derive(Clone)]
pub enum InputCancel {
	/// `ChunkedRequest` の取得の取り消し
	Chunk(ChunkCancel),
	/// PipeInput の子のプロセスツリーの終了
	Pipe(PipeCancel),
}

impl InputCancel {
	/// 取得を取り消す。2 回目以降は何もしない。
	///
	/// # 呼び出し例
	/// `built.cancel.cancel();`
	pub fn cancel(&self) {
		match self {
			Self::Chunk(cancel) => cancel.cancel(),
			Self::Pipe(cancel) => cancel.cancel(),
		}
	}

	/// 取り消したか。
	///
	/// # 呼び出し例
	/// `assert!(built.cancel.is_cancelled());`
	pub fn is_cancelled(&self) -> bool {
		match self {
			Self::Chunk(cancel) => cancel.is_cancelled(),
			Self::Pipe(cancel) => cancel.is_cancelled(),
		}
	}
}

/// `InputFactory::build` が作った入力と、その付属物。
pub struct BuiltInput {
	/// Songbird の入力
	pub input: Input,
	/// 入力の失敗の記録。曲の終わりに見て `TrackEnded` か `TrackFailed` かを決める
	pub failure: ChunkFailure,
	/// 取得の取り消しの口
	pub cancel: InputCancel,
	/// ミキサーの読み取りの見張り
	pub activity: ReadActivity,
}

/// 再生の入力を作る。`SongbirdBackend` が全セッションで共有する。
///
/// 呼び出し方:
/// ```ignore
/// let built = inputs.build(&request)?;
/// ```
pub struct InputFactory {
	/// YouTube と Bandcamp の取得に使う Client
	pub client: reqwest::Client,
	/// 添付と直リンクの取得に使う、LAN などのアドレスを断る Client
	pub guarded_client: GuardedClient,
	/// SoundCloud とニコニコ動画の一覧・鍵・断片の取得に使う、転送をたどらない Client
	pub hls_client: reqwest::Client,
	pub refresher: Arc<dyn UrlRefresher>,
	pub chunk: ChunkConfig,
	/// SoundCloud の一覧の取り直しの設定 (`[soundcloud]` の許可のホストと断片の数の上限、上限時間。暗号化は断る)
	pub hls_soundcloud: HlsRefreshConfig,
	/// ニコニコ動画の一覧の取り直しの設定 (`[niconico]` の許可のホストと断片の数の上限、上限時間。AES-128 を受け付ける)
	pub hls_niconico: HlsRefreshConfig,
	/// PipeInput の起動方法。更新で環境が替わると入れ替わるため、`build` のたびに読む
	pub pipe: Arc<ArcSwap<PipeSpec>>,
	pub job: Arc<Job>,
	/// PipeInput に渡す URL の雛形 (ui.watch_url)。`{id}` を動画 ID に置き換える
	pub watch_url: String,
}

impl InputFactory {
	/// 要求から Songbird の入力を作る。
	///
	/// - `use_pipe` なら `PipeInput` を起動する。起動の方法と URL は `pipe_target` で決める。
	///   子の起動を伴う同期の処理のため、非同期の文脈からは `spawn_blocking` の中で呼ぶ
	/// - 解決結果が断片の目録 (`hls`) を持てば、`HlsRequest` を転送をたどらない Client (`hls_client`) で作る。
	///   取り直しの設定は曲の種類で選ぶ (ニコニコ動画は `hls_niconico`、それ以外は `hls_soundcloud`)。
	///   音声の層からは `ChunkedRequest` と同じに見える (取り消しは `InputCancel::Chunk`)
	/// - そうでなければ `request.stream` から `ChunkedRequest` を作る。通信は最初の読み取りまで行わない
	/// - 添付と直リンクの曲は PipeInput にしない。`ChunkedRequest` は、URL を `GuardedClient::check` で
	///   確かめてから守りの Client で作る (IP の直書きの LAN のアドレスは名前の解決を通らないため)
	///
	/// # 引数
	/// - `request`: 再生の要求
	///
	/// # 戻り値
	/// 入力、失敗の記録 (曲の終わりに見る)、取り消しの口、読み取りの見張り
	///
	/// # エラー
	/// `AudioError::Failed`: `use_pipe` でなく `stream` が無い、`PipeInput` の起動に失敗した、
	/// 添付と直リンクの曲に `use_pipe` を求められた、その URL が読めないか確認を通らない。
	/// 確認を通らないときは要求を送らない
	///
	/// # 例
	/// `let built = inputs.build(&request)?;`
	pub fn build(&self, request: &PlayRequest) -> Result<BuiltInput, AudioError> {
		self.build_warmed(request, None)
	}

	/// 要求から Songbird の入力を作る。接続の待ちの間に取り始めた最初のチャンクがあれば使う。
	///
	/// - 入力の作り方は `build` と同じ
	/// - `first_chunks` が与えられ、YouTube などの `ChunkedRequest` で流す曲 (添付と直リンク・断片の目録・PipeInput を除く) なら、
	///   曲と URL に合う預けを取り出して入力に渡す (`ChunkedRequest::with_first_chunk`)。
	///   入力の最初の取得は、範囲が合えば要求の代わりにその結果を使う
	///
	/// # 引数
	/// - `request`: 再生の要求
	/// - `first_chunks`: 最初のチャンクの預かり。None なら使わない
	///
	/// # 戻り値
	/// 入力、失敗の記録、取り消しの口、読み取りの見張り
	///
	/// # エラー
	/// `build` と同じ
	///
	/// # 例
	/// `let built = inputs.build_warmed(&request, Some(&first_chunks))?;`
	pub fn build_warmed(
		&self,
		request: &PlayRequest,
		first_chunks: Option<&FirstChunks>,
	) -> Result<BuiltInput, AudioError> {
		let guarded = request.key.kind().is_user_file();
		if request.use_pipe {
			if guarded {
				return Err(AudioError::Failed(MSG_NO_PIPE_FOR_DIRECT.to_owned()));
			}
			let (spec, url) = self.pipe_target(&request.key);
			let pipe = PipeInput::spawn(&spec, &url, &self.job)?;
			let failure = pipe.failure();
			let cancel = InputCancel::Pipe(pipe.cancel_handle());
			let activity = pipe.read_activity();
			return Ok(BuiltInput {
				input: pipe.into_input(),
				failure,
				cancel,
				activity,
			});
		}
		let Some(stream) = request.stream.clone() else {
			return Err(AudioError::Failed(format!(
				"解決結果が無いため再生できません: {}",
				request.key.log_label()
			)));
		};
		// 添付と直リンクの曲は目録を持たない (SoundCloud とニコニコ動画の解決だけが作る)。持っていても守りの道を通す
		if let (false, Some(index)) = (guarded, stream.hls.clone()) {
			let hls = self.hls_config_for(request.key.kind()).clone();
			return Ok(self.build_hls(stream, index, hls));
		}
		let (client, first) = if guarded {
			(self.checked_client(&stream.url)?, None)
		} else {
			let first = first_chunks.and_then(|chunks| chunks.take(&stream.key, &stream.url));
			(self.client.clone(), first)
		};
		let chunked = ChunkedRequest::new(
			client,
			stream,
			Arc::clone(&self.refresher),
			self.chunk.clone(),
		)
		.with_first_chunk(first);
		let failure = chunked.failure();
		let cancel = InputCancel::Chunk(chunked.cancel_handle());
		let activity = chunked.read_activity();
		Ok(BuiltInput {
			input: Input::from(chunked),
			failure,
			cancel,
			activity,
		})
	}

	/// PipeInput の起動の方法と、yt-dlp に渡す URL を決める。
	///
	/// - URL は、YouTube は `watch_url` の `{id}` を動画 ID にしたもの、それ以外 (SoundCloud・Bandcamp・
	///   ニコニコ動画) は識別子の URL そのもの (SoundCloud はページの形も番号の形も yt-dlp が扱う)
	/// - SoundCloud の曲は Cookie の指定 (`PipeSpec::cookie_args`) を外す (ブラウザのログインの Cookie を使わない)。
	///   YouTube・Bandcamp・ニコニコ動画は設定のまま付ける
	/// - 起動の方法は更新で入れ替わるため、呼ぶたびに今のものを読む
	///
	/// # 引数
	/// - `key`: 曲の識別子 (添付と直リンクは PipeInput にしないため、呼び出し側で除く)
	///
	/// # 戻り値
	/// 起動の方法と URL
	///
	/// # 例
	/// ```ignore
	/// let (spec, url) = inputs.pipe_target(&request.key);
	/// let pipe = PipeInput::spawn(&spec, &url, &job)?;
	/// ```
	pub fn pipe_target(&self, key: &TrackKey) -> (PipeSpec, String) {
		let kind = key.kind();
		let url = match kind {
			TrackKind::YouTube => self.watch_url.replace(VIDEO_ID_PLACEHOLDER, &key.0),
			_ => key.0.clone(),
		};
		let spec = self.pipe.load();
		let spec = if kind == TrackKind::SoundCloud {
			spec.without_cookies()
		} else {
			PipeSpec::clone(&spec)
		};
		(spec, url)
	}

	/// 曲の種類に合う一覧の取り直しの設定を返す。
	///
	/// - ニコニコ動画は `hls_niconico`、それ以外 (目録を作るのは SoundCloud だけ) は `hls_soundcloud`
	///
	/// # 引数
	/// - `kind`: 曲の種類
	///
	/// # 戻り値
	/// 取り直しの設定
	///
	/// # 例
	/// `let hls = self.hls_config_for(request.key.kind()).clone();`
	fn hls_config_for(&self, kind: TrackKind) -> &HlsRefreshConfig {
		match kind {
			TrackKind::Niconico => &self.hls_niconico,
			_ => &self.hls_soundcloud,
		}
	}

	/// YouTube の解決結果の最初のチャンク (`[0, 読み手が待つ取得の大きさ)`) を取り始め、`first_chunks` に預ける。待たずに返る。
	///
	/// - 接続の完了を待つ間に最初の取得 (TLS の接続の確立を含む) を済ませ、接続の後の最初の音を早めるためのもの
	/// - `ChunkedRequest` と同じ Client (`client`) と設定 (`chunk`) で取る。取得の確かめも入力の要求と同じ
	///   (`FirstChunk::spawn`)。再生の入力は `build_warmed` で預けを受け取る
	/// - 対象は YouTube の、`ChunkedRequest` で流す曲だけ (断片の目録・ライブ配信・https 以外は除く)。
	///   `available_at` がまだ先の URL は 403 を返すため取らない
	/// - 使われなかった預けは `first_chunks` の期限で捨てられ、取得も止まる
	/// - 同じ曲と URL の預けがあれば取り直さない (温めが重なっても、取り始めた取得を捨てないため)
	/// - tokio のランタイムの中で呼ぶ
	///
	/// # 引数
	/// - `stream`: すぐ再生する曲の解決結果
	/// - `first_chunks`: 預け先 (音声のバックエンドが 1 つ持つ)
	///
	/// # 例
	/// `inputs.warm_up(&stream, &first_chunks);`
	pub fn warm_up(&self, stream: &ResolvedStream, first_chunks: &Arc<FirstChunks>) {
		let chunked =
			stream.key.kind() == TrackKind::YouTube && !stream.uses_pipe() && stream.hls.is_none();
		let available = stream
			.available_at
			.is_none_or(|available_at| available_at <= now_secs());
		if !chunked || !available || first_chunks.contains(&stream.key, &stream.url) {
			return;
		}
		if let Some(chunk) = FirstChunk::spawn(&self.client, stream, &self.chunk) {
			first_chunks.store(stream.key.clone(), stream.url.clone(), chunk);
		}
	}

	/// 断片の目録から `HlsRequest` の入力を作る。通信は最初の中身の読み取りまで行わない。
	///
	/// - 取得は転送をたどらない `hls_client` で行う (許可の外のホストへ要求を送らないため)
	/// - 取り直しは `refresher` と、曲の種類で選んだ設定 (`hls`) で行う
	///
	/// # 引数
	/// - `stream`: 解決結果 (取り直しに識別子と形式を使う)
	/// - `index`: 解決結果の断片の目録
	/// - `hls`: 曲の種類に合う一覧の取り直しの設定 (`hls_config_for`)
	///
	/// # 戻り値
	/// 入力、失敗の記録、取り消しの口 (`InputCancel::Chunk`)、読み取りの見張り
	///
	/// # 例
	/// `return Ok(self.build_hls(stream, index, hls));`
	fn build_hls(
		&self,
		stream: ResolvedStream,
		index: Arc<HlsIndex>,
		hls: HlsRefreshConfig,
	) -> BuiltInput {
		let hls = HlsRequest::new(
			self.hls_client.clone(),
			stream,
			index,
			Arc::clone(&self.refresher),
			self.chunk.clone(),
			hls,
		);
		let failure = hls.failure();
		let cancel = InputCancel::Chunk(hls.cancel_handle());
		let activity = hls.read_activity();
		BuiltInput {
			input: Input::from(hls),
			failure,
			cancel,
			activity,
		}
	}

	/// 添付と直リンクの URL を確かめ、取得に使う守りの Client を返す。
	///
	/// - 断ったときはホストと確かめの誤り (断ったアドレスを含む) だけを WARN に出す。
	///   URL の全体は署名を含みうるため、ログにもエラーの文言にも出さない
	///
	/// # 引数
	/// - `url`: 解決結果の URL
	///
	/// # 戻り値
	/// 確かめを通った URL の取得に使う Client
	///
	/// # エラー
	/// `AudioError::Failed`: URL が読めない、または `GuardedClient::check` を通らない
	///
	/// # 例
	/// `let client = self.checked_client(&stream.url)?;`
	fn checked_client(&self, url: &str) -> Result<reqwest::Client, AudioError> {
		let parsed =
			Url::parse(url).map_err(|_| AudioError::Failed(MSG_INVALID_STREAM_URL.to_owned()))?;
		if let Err(error) = self.guarded_client.check(&parsed) {
			tracing::warn!(
				host = parsed.host_str().unwrap_or(""),
				%error,
				"音声ファイルの URL を確かめた結果、取得を断りました"
			);
			return Err(AudioError::Failed(MSG_BLOCKED_STREAM_URL.to_owned()));
		}
		Ok(self.guarded_client.prechecked_client())
	}
}

/// 曲のイベントのうち、ハンドラが扱うもの。
#[derive(Debug, Clone, Copy)]
enum TrackHook {
	/// 再生を始めた (一時停止からの再開、準備済みの曲の開始)。準備の前にも届く。
	Play,
	/// 入力の準備ができた (最初の開始と、準備の前に `Play` を受けた曲の開始はこれで知る)。
	Playable,
	/// 終わった (止めた、最後まで読んだ、失敗した)。
	End,
	/// 失敗した。
	Error,
}

impl TrackHook {
	/// 登録する Songbird の曲のイベント。
	fn event(self) -> TrackEvent {
		match self {
			Self::Play => TrackEvent::Play,
			Self::Playable => TrackEvent::Playable,
			Self::End => TrackEvent::End,
			Self::Error => TrackEvent::Error,
		}
	}
}

/// 曲のイベントのハンドラ。`TrackGate` を通ったものだけを `EventSink` へ渡す。
struct TrackHandler {
	hook: TrackHook,
	gate: Arc<TrackGate>,
	sink: EventSink,
}

#[async_trait]
impl EventHandler for TrackHandler {
	/// イベントを `AudioEvent` に変えて送る。ハンドラは登録したまま残す (None を返す)。
	async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
		let state: Option<&TrackState> = match ctx {
			EventContext::Track(tracks) => tracks.first().map(|(state, _)| *state),
			_ => None,
		};
		let event = match self.hook {
			// どちらも、再生中で準備ができているときだけ開始とする (2 回目以降は門が捨てる)
			TrackHook::Play | TrackHook::Playable => {
				if track_start_ready(state) {
					self.gate.start()
				} else {
					None
				}
			}
			TrackHook::End | TrackHook::Error => {
				if let Some(state) = state {
					self.gate.record_position(state.position);
				}
				let error = state.and_then(|s| match &s.playing {
					PlayMode::Errored(error) => Some(error.to_string()),
					_ => None,
				});
				// PipeInput の子の終了コードの確定を待ってから、自然な終わりか失敗かを決める
				self.gate.wait_failure_settled().await;
				match (self.hook, error) {
					(TrackHook::Error, None) => self.gate.finish(Some(UNKNOWN_PLAY_ERROR)),
					(_, error) => self.gate.finish(error.as_deref()),
				}
			}
		};
		if let Some(event) = event {
			self.sink.emit(event);
		}
		None
	}
}

/// 接続のイベント (接続、切断、自動の再接続) のハンドラ。
struct CoreHandler {
	sink: EventSink,
	/// 切断の時点の Call のチャンネルを確かめるための Call。
	/// Call のイベントの中に置くため弱参照で持つ (強参照だと Call と循環する)
	call: Weak<Mutex<Call>>,
	/// Call のロックを待つ上限 (`VoiceLimits::call`)
	lock_limit: Duration,
}

impl CoreHandler {
	/// 今の Call のチャンネルを確かめる。
	///
	/// - Call が無い、またはロックが `lock_limit` までに取れなければ `CallChannel::Unknown`
	///
	/// # 戻り値
	/// Call のチャンネルの見え方
	///
	/// # 例
	/// `let call = self.observe_call().await;`
	async fn observe_call(&self) -> CallChannel {
		let Some(call) = self.call.upgrade() else {
			return CallChannel::Unknown;
		};
		let observed = match timeout(self.lock_limit, call.lock()).await {
			Ok(guard) => match guard.current_channel() {
				Some(channel) => CallChannel::In(channel.get()),
				None => CallChannel::Left,
			},
			Err(_) => CallChannel::Unknown,
		};
		observed
	}
}

#[async_trait]
impl EventHandler for CoreHandler {
	/// `DriverDisconnect` を `Disconnected`、`DriverReconnect` を `Reconnected` にして送る。
	///
	/// - `DriverConnect` (自動の再接続でない新しい接続) は接続の状態を戻す。セッションの今のチャンネルと
	///   違うチャンネルの接続なら (利用者が Bot を別のチャンネルへ移した)、今のチャンネルを移動先にして `Moved` を送る
	/// - `DriverDisconnect` は、移動の前のチャンネルの接続の終わりなら送らない (`disconnect_is_left`)。
	///   Call が報告と同じチャンネルに居れば、外からの移動・切断の Gateway の知らせが遅れて届くのを
	///   `MOVE_SETTLE` の上限まで待ってから決める (`settle_call_channel`)。待つ間はイベントのタスクが止まる
	/// - 接続の状態は待つ前に切れたことにする (待つ間の位置の問い合わせが Songbird を待たないように)
	async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
		match ctx {
			EventContext::DriverConnect(data) => {
				self.sink.set_link_up(true);
				let connected = data.channel_id.get();
				if let Some(channel) = moved_channel(self.sink.voice_channel(), connected) {
					tracing::info!(
						guild = self.sink.guild().get(),
						from = self.sink.voice_channel(),
						to = channel,
						"Bot が別のボイスチャンネルへ移されました"
					);
					self.sink.set_voice_channel(channel);
					if let Some(channel) = ChannelId::new_checked(channel) {
						self.sink.emit(AudioEvent::Moved { channel });
					}
				}
			}
			EventContext::DriverDisconnect(data) => {
				let reason = disconnect_kind(data.reason);
				let channel = data.channel_id.get();
				// 前のチャンネルの終わりでも、新しい接続ができるまではつながっていない
				self.sink.set_link_up(false);
				// 前のチャンネルの接続が Gateway の移動の知らせより先に閉じたときは、知らせを待ってから決める
				let call = settle_call_channel(channel, MOVE_SETTLE, || self.observe_call()).await;
				let left = disconnect_is_left(self.sink.voice_channel(), call, channel);
				tracing::info!(
					guild = self.sink.guild().get(),
					channel,
					songbird_reason = ?data.reason,
					songbird_kind = ?data.kind,
					kind = ?reason,
					?call,
					left,
					"ボイスの接続が切れました"
				);
				if left {
					// 移動の前のチャンネルの接続の終わり。新しい接続は Songbird が続けて作る (`DriverConnect`)
					tracing::info!(
						guild = self.sink.guild().get(),
						channel,
						"移動の前のチャンネルの接続の終わりのため、切断として扱いません"
					);
					self.sink.hold_disconnect();
				} else {
					self.sink.emit(AudioEvent::Disconnected { reason });
				}
			}
			EventContext::DriverReconnect(_) => {
				self.sink.set_link_up(true);
				self.sink.emit(AudioEvent::Reconnected);
			}
			_ => {}
		}
		None
	}
}

/// 上限時間で打ち切る。時間切れは `AudioError::Timeout`。
///
/// # 例
/// `let info = bounded(limit, async { ... }).await?;`
async fn bounded<T>(
	limit: Duration,
	call: impl Future<Output = Result<T, AudioError>>,
) -> Result<T, AudioError> {
	timeout(limit, call)
		.await
		.unwrap_or(Err(AudioError::Timeout))
}

/// 曲の操作のエラーを変える。
///
/// - 曲がもう終わっている (`Finished`) なら成功として扱う (終わりはイベントでアクターへ届く)
///
/// # 例
/// `ignore_finished(handle.pause())?;`
fn ignore_finished(result: Result<(), ControlError>) -> Result<(), AudioError> {
	match result {
		Ok(()) | Err(ControlError::Finished) => Ok(()),
		Err(error) => Err(AudioError::Failed(error.to_string())),
	}
}

/// 終わっている曲の終わりのイベントが届いていなければ、門を通して送る (`TrackGate::observe_done`)。
///
/// # 引数
/// - `sink`: 送り口
/// - `gate`: 曲の門
/// - `play_error`: Songbird の状態が示す再生の失敗の文言。分からなければ None
///
/// # 例
/// `emit_missed_end(&sink, &gate, None);`
fn emit_missed_end(sink: &EventSink, gate: &TrackGate, play_error: Option<&str>) {
	if let Some(event) = gate.observe_done(play_error) {
		tracing::warn!(
			guild = sink.guild().get(),
			?event,
			"曲が終わっているのに終わりの知らせが届いていないため、終わりとして扱います"
		);
		sink.emit(event);
	}
}

/// 参加の後に、Call のチャンネルから取りこぼした切断と移動を補う。
///
/// - 接続のイベントは参加の前に登録しているが、Gateway の側の移動・切断の知らせは参加の途中に Call へ反映され、
///   音声の接続のイベントとして届かないことがある
/// - Call がどこにも居なければ (参加の直後に切断された)、接続が切れたものとして `Lost` を送る (アクターの回復に任せる)。
///   ただしハンドラが既に切断を受けていれば (`EventSink::link_up` が false)、ハンドラの知らせに任せて送らない
/// - Call がセッションの今のチャンネルと別のチャンネルに居れば (参加の直後に移された)、今のチャンネルを移動先にして
///   `Moved` を送る。ハンドラが既に移動を知らせていれば、今のチャンネルが移動先になっているため送らない
/// - 送り口は `deferred` のため、イベントはアクターがセッションを受け取ってから届く
///
/// # 引数
/// - `sink`: セッションの送り口 (今のチャンネルは参加を頼んだチャンネル、またはハンドラが移した先)
/// - `observed`: 参加の後の Call のチャンネル (`Call::current_channel`)
///
/// # 例
/// `check_after_register(&sink, call.current_channel().map(|c| c.get()));`
fn check_after_register(sink: &EventSink, observed: Option<u64>) {
	let requested = sink.voice_channel();
	match observed {
		None if !sink.link_up() => {
			tracing::debug!(
				guild = sink.guild().get(),
				"参加の直後の切断はハンドラが受けているため、ここでは知らせません"
			);
		}
		None => {
			tracing::warn!(
				guild = sink.guild().get(),
				"参加の直後に接続が切れていたため、切断として知らせます"
			);
			sink.set_link_up(false);
			sink.emit(AudioEvent::Disconnected {
				reason: DisconnectKind::Lost,
			});
		}
		Some(channel) if channel != requested => {
			tracing::info!(
				guild = sink.guild().get(),
				from = requested,
				to = channel,
				"参加の直後に別のボイスチャンネルへ移されていました"
			);
			sink.set_voice_channel(channel);
			if let Some(channel) = ChannelId::new_checked(channel) {
				sink.emit(AudioEvent::Moved { channel });
			}
		}
		Some(_) => {}
	}
}

/// 曲の操作のエラーを `AudioError::Failed` に変える。
///
/// # 例
/// `let position = handle.seek_async(at).await.map_err(control_error)?;`
fn control_error(error: ControlError) -> AudioError {
	AudioError::Failed(error.to_string())
}

/// 再生中または準備中の 1 曲。
struct Slot {
	track: TrackId,
	handle: TrackHandle,
	gate: Arc<TrackGate>,
	seekable: bool,
	/// 取得の取り消しの口
	cancel: InputCancel,
	/// ミキサーの読み取りの見張り
	activity: ReadActivity,
}

impl Slot {
	/// 曲を止める。終わりのイベントは送る (`TrackEnded`)。
	///
	/// - 止める命令を送ってから取得を取り消す。ミキサーが取得の待ちで止まっていても、
	///   取り消しで読み取りが終わり、命令を処理できるようになる
	/// - 取り消しで読めなくなったことを Songbird が失敗と報告しても、門が `TrackEnded` にする
	fn stop(&self) {
		self.gate.mark_stopped();
		if let Err(error) = ignore_finished(self.handle.stop()) {
			tracing::debug!(track = self.track.0, %error, "曲を止められません");
		}
		self.cancel.cancel();
	}

	/// イベントを送らずに曲を止めて捨てる。
	fn discard(self) {
		self.gate.silence();
		self.stop();
	}

	/// 曲への指示を頼めなかったとき、イベントを送らずに曲を捨て、呼び出し元へ返す失敗を作る。
	///
	/// # 引数
	/// - `what`: 頼めなかった指示の説明 (例: "シークを頼めません")
	///
	/// # 戻り値
	/// 曲の番号を添えた `AudioError::Failed`
	///
	/// # 呼び出し例
	/// ```ignore
	/// return Err(slot.discard_failed("シークを頼めません"));
	/// ```
	fn discard_failed(self, what: &str) -> AudioError {
		let track = self.track;
		self.discard();
		AudioError::Failed(format!("{what} (曲 {})", track.0))
	}
}

/// Songbird の 1 つの接続のセッション。
struct SongbirdSession {
	guild: GuildId,
	call: Arc<Mutex<Call>>,
	manager: Option<Arc<Songbird>>,
	inputs: Arc<InputFactory>,
	/// 呼び出しの上限時間 (`call`、`join`)
	limits: VoiceLimits,
	track_ids: Arc<AtomicU64>,
	sink: EventSink,
	current: Option<Slot>,
	preloaded: Option<Slot>,
	last_health: std::sync::Mutex<VoiceHealth>,
	/// Call の持ち主の記録と、このセッションの通し番号。None は持ち主の確認をしない (試験の Call)
	owner: Option<(Arc<CallOwners>, u64)>,
	/// 退出の知らせの待ちの印。退出を送る前に付ける
	leaves: Arc<LeaveWatch>,
	/// 接続の待ちの間に取り始めた最初のチャンクの預かり。バックエンド全体で共有する
	first_chunks: Arc<FirstChunks>,
}

/// セッションを作る。試験と `SongbirdBackend::connect` が使う。
///
/// - 接続のイベント (切断、再接続) は登録しない。登録は `connect` が行う
/// - Call の持ち主の確認をしない (常に持ち主として退出する)
/// - 最初のチャンクの預かりは空のものを持つ (預けを使わない)
///
/// # 引数
/// - `guild`: サーバー
/// - `call`: 接続済みの Call、または `Call::standalone`
/// - `manager`: 退出と移動に使う。None なら退出で `remove` せず、`move_to` は `NotConnected`
/// - `inputs`: 入力を作る口
/// - `voice`: タイムアウトの設定
/// - `track_ids`: `TrackId` の払い出し。バックエンド全体で共有する
/// - `events`: アクターのメールボックス
/// - `event_send_timeout`: イベント 1 件の送信を待つ上限
///
/// # 戻り値
/// 音声セッション
///
/// # 例
/// `let session = session_from_call(guild, call, None, inputs, voice, ids, tx, Duration::from_secs(5));`
#[allow(clippy::too_many_arguments)]
pub fn session_from_call(
	guild: GuildId,
	call: Arc<Mutex<Call>>,
	manager: Option<Arc<Songbird>>,
	inputs: Arc<InputFactory>,
	voice: VoiceConfig,
	track_ids: Arc<AtomicU64>,
	events: mpsc::Sender<GuildMessage>,
	event_send_timeout: Duration,
) -> Box<dyn VoiceSession> {
	Box::new(SongbirdSession::new(
		guild,
		call,
		manager,
		inputs,
		VoiceLimits::new(&voice),
		track_ids,
		EventSink::new(guild, events, event_send_timeout),
		None,
		Arc::new(LeaveWatch::disabled()),
		Arc::new(FirstChunks::default()),
	))
}

impl SongbirdSession {
	/// セッションを組み立てる。
	#[allow(clippy::too_many_arguments)]
	fn new(
		guild: GuildId,
		call: Arc<Mutex<Call>>,
		manager: Option<Arc<Songbird>>,
		inputs: Arc<InputFactory>,
		limits: VoiceLimits,
		track_ids: Arc<AtomicU64>,
		sink: EventSink,
		owner: Option<(Arc<CallOwners>, u64)>,
		leaves: Arc<LeaveWatch>,
		first_chunks: Arc<FirstChunks>,
	) -> Self {
		Self {
			guild,
			call,
			manager,
			inputs,
			limits,
			track_ids,
			sink,
			current: None,
			preloaded: None,
			last_health: std::sync::Mutex::new(VoiceHealth::default()),
			owner,
			leaves,
			first_chunks,
		}
	}

	/// Songbird の 1 回の呼び出しの上限 (`VoiceLimits::call`)。
	fn call_timeout(&self) -> Duration {
		self.limits.call()
	}

	/// 接続の上限 (`VoiceLimits::join`)。
	fn join_timeout(&self) -> Duration {
		self.limits.join()
	}

	/// 入力を作る。PipeInput は tokio のワーカーを塞がないよう `spawn_blocking` の中で起動する。
	///
	/// - PipeInput の起動の上限は `call_timeout`。超えたら待たずに失敗を返す。
	///   起動が後から終わった入力は捨てられ、子は kill される
	/// - PipeInput でない入力は、接続の待ちの間に取り始めた最初のチャンクがあれば使う (`InputFactory::build_warmed`)
	///
	/// # 引数
	/// - `request`: 再生の要求
	///
	/// # 戻り値
	/// 作った入力
	///
	/// # エラー
	/// 入力の作成の失敗、PipeInput の起動の時間切れ・異常終了は `Failed`
	///
	/// # 例
	/// `let built = self.build_input(&request).await?;`
	async fn build_input(&self, request: &PlayRequest) -> Result<BuiltInput, AudioError> {
		if !request.use_pipe {
			return self
				.inputs
				.build_warmed(request, Some(self.first_chunks.as_ref()));
		}
		let inputs = Arc::clone(&self.inputs);
		let owned = request.clone();
		let task = tokio::task::spawn_blocking(move || inputs.build(&owned));
		match timeout(self.call_timeout(), task).await {
			Ok(Ok(built)) => built,
			Ok(Err(error)) => Err(AudioError::Failed(format!(
				"yt-dlp の起動が異常終了しました: {error}"
			))),
			Err(_) => Err(AudioError::Failed(
				"yt-dlp の起動が時間内に終わりません".to_owned(),
			)),
		}
	}

	/// 曲を作り、イベントのハンドラを付けて Call に載せる。
	///
	/// - ハンドラは Call に載せる前に付ける (載せた直後のイベントを取りこぼさない)
	/// - `paused` なら一時停止のまま載せる
	///
	/// # エラー
	/// 入力の作成の失敗は `Failed`、Call のロックの時間切れは `Timeout`
	async fn load(&self, request: &PlayRequest, paused: bool) -> Result<Slot, AudioError> {
		let BuiltInput {
			input,
			failure,
			cancel,
			activity,
		} = self.build_input(request).await?;
		let track = TrackId(self.track_ids.fetch_add(1, Ordering::SeqCst));
		let gate = Arc::new(TrackGate::new(track, Some(failure)));
		let mut songbird_track = Track::new(input).volume(request.volume);
		if paused {
			songbird_track = songbird_track.pause();
		}
		for hook in [
			TrackHook::Play,
			TrackHook::Playable,
			TrackHook::End,
			TrackHook::Error,
		] {
			let handler = TrackHandler {
				hook,
				gate: Arc::clone(&gate),
				sink: self.sink.clone(),
			};
			songbird_track.events.add_event(
				EventData::new(Event::Track(hook.event()), handler),
				Duration::ZERO,
			);
		}
		let call = Arc::clone(&self.call);
		let played = bounded(self.call_timeout(), async move {
			Ok(call.lock().await.play(songbird_track))
		})
		.await;
		let handle = match played {
			Ok(handle) => handle,
			Err(error) => {
				// 載せられなかった入力の取得を残さない
				cancel.cancel();
				return Err(error);
			}
		};
		Ok(Slot {
			track,
			handle,
			gate,
			seekable: !request.use_pipe,
			cancel,
			activity,
		})
	}

	/// Call をロックして処理する。上限は `call_timeout`。
	async fn with_call<T: Send>(
		&self,
		action: impl FnOnce(&mut Call) -> T + Send,
	) -> Result<T, AudioError> {
		let call = Arc::clone(&self.call);
		bounded(self.call_timeout(), async move {
			Ok(action(&mut *call.lock().await))
		})
		.await
	}

	/// 今の健全性を読む。Call がロック中なら前の値を返す。
	fn read_health(&self) -> VoiceHealth {
		let mut last = self
			.last_health
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		if let Ok(call) = self.call.try_lock() {
			let stats = call.dave_tx_stats();
			*last = VoiceHealth {
				dave_version: Some(stats.protocol_version),
				encrypted_frames: stats.encrypted_frames,
				plaintext_frames: stats.plaintext_frames,
				withheld_frames: stats.withheld_frames,
			};
		}
		last.clone()
	}
}

#[async_trait]
impl VoiceSession for SongbirdSession {
	/// 今の曲を止め、新しい曲を再生する。
	///
	/// - `start_at` が 0 より後なら、シークを頼んで待たずに返す。シークの失敗は曲の失敗
	///   (`TrackFailed`) として届く。PipeInput はシークせず、先頭から再生してログに残す
	/// - 待たないのは、シークが入力の作成と取得 (`available_at` までの待ちを含む) を伴い、
	///   呼び出しの上限を超えると切断として扱われるため
	/// - シークが終わるまで `position` は `start_at` より前を返さない (位置の保存と回復が 0 に戻らないように)
	/// - `paused` なら一時停止のまま載せる。シークが無ければ入力の準備 (`make_playable`) を頼み、再開を速くする
	///   (シークを頼んだときは、シークが入力を作る)
	async fn play(&mut self, request: PlayRequest) -> Result<TrackId, AudioError> {
		if let Some(old) = self.current.take() {
			old.stop();
		}
		let slot = self.load(&request, request.paused).await?;
		let seeking = !request.start_at.is_zero() && slot.seekable;
		if request.paused && !seeking && slot.handle.make_playable().is_hung_up() {
			return Err(slot.discard_failed("曲の準備を頼めません"));
		}
		if !request.start_at.is_zero() {
			if slot.seekable {
				slot.gate.set_pending_start(request.start_at);
				if slot.handle.seek(request.start_at).is_hung_up() {
					return Err(slot.discard_failed("シークを頼めません"));
				}
			} else {
				tracing::info!(
					guild = self.guild.get(),
					track = slot.track.0,
					start_at = ?request.start_at,
					"PipeInput はシークできないため先頭から再生します"
				);
			}
		}
		let track = slot.track;
		self.current = Some(slot);
		Ok(track)
	}

	/// 次の曲を一時停止のまま載せ、入力の準備を頼む。準備した曲は 1 つだけ持つ。
	///
	/// - 前の準備はイベントを送らずに捨てる
	/// - 準備の完了は待たない (取得の待ちで呼び出しの上限を超えないように)。
	///   準備の失敗は `start_preloaded` の失敗、または曲の失敗として届く
	async fn preload(&mut self, request: PlayRequest) -> Result<TrackId, AudioError> {
		if let Some(old) = self.preloaded.take() {
			old.discard();
		}
		let slot = self.load(&request, true).await?;
		if slot.handle.make_playable().is_hung_up() {
			return Err(slot.discard_failed("曲の準備を頼めません"));
		}
		let track = slot.track;
		self.preloaded = Some(slot);
		Ok(track)
	}

	/// 今の曲を止め、準備した曲の再生を始める。
	///
	/// # エラー
	/// 準備した曲が `track` でない、または始められない (準備に失敗して終わっていた) なら `Failed`
	async fn start_preloaded(&mut self, track: TrackId) -> Result<(), AudioError> {
		let slot = match self.preloaded.take() {
			Some(slot) if slot.track == track => slot,
			other => {
				self.preloaded = other;
				return Err(AudioError::Failed(format!(
					"準備していない曲です (曲 {})",
					track.0
				)));
			}
		};
		if let Some(old) = self.current.take() {
			old.stop();
		}
		if let Err(error) = slot.handle.play() {
			slot.discard();
			return Err(control_error(error));
		}
		self.current = Some(slot);
		Ok(())
	}

	/// 準備した曲が `track` なら、イベントを送らずに止めて捨てる。知らなければ何もしない。
	async fn drop_preloaded(&mut self, track: TrackId) -> Result<(), AudioError> {
		match self.preloaded.take() {
			Some(slot) if slot.track == track => slot.discard(),
			other => self.preloaded = other,
		}
		Ok(())
	}

	/// 今の曲を止める (`TrackEnded` が届く)。準備した曲は残す。
	async fn stop(&mut self) -> Result<(), AudioError> {
		if let Some(slot) = self.current.take() {
			slot.stop();
		}
		Ok(())
	}

	/// 今の曲を一時停止する。曲が無い、または終わっていれば何もしない。
	async fn pause(&mut self) -> Result<(), AudioError> {
		match &self.current {
			Some(slot) => ignore_finished(slot.handle.pause()),
			None => Ok(()),
		}
	}

	/// 今の曲の一時停止を解除する。曲が無い、または終わっていれば何もしない。
	async fn resume(&mut self) -> Result<(), AudioError> {
		match &self.current {
			Some(slot) => ignore_finished(slot.handle.play()),
			None => Ok(()),
		}
	}

	/// 今の曲の位置を移すよう頼み、移る先の位置を返す。シークの完了は待たない。
	///
	/// - 待たないのは、シークが入力の取得 (`available_at` までの待ち、再試行を含む) を伴い、
	///   呼び出しの上限 (`call_timeout`) を超えると切断として扱われるため
	/// - シークの失敗は曲の失敗 (`TrackFailed`) として届く
	/// - シークが終わるまで `position` は移る先より前を返さない (`play` の `start_at` と同じ扱い)
	///
	/// # エラー
	/// 曲が無い、PipeInput の曲、シークを頼めない (曲が終わっている) ときは `Failed`
	async fn seek(&mut self, position: Duration) -> Result<Duration, AudioError> {
		let Some(slot) = &self.current else {
			return Err(AudioError::Failed("再生中の曲がありません".to_owned()));
		};
		if !slot.seekable {
			return Err(AudioError::Failed(
				"PipeInput の曲はシークできません".to_owned(),
			));
		}
		// 利用者のシークの位置が新しい基準になる。終わるまでは移る先の位置で補う
		slot.gate.set_pending_start(position);
		if slot.handle.seek(position).is_hung_up() {
			slot.gate.clear_pending_start();
			return Err(AudioError::Failed(format!(
				"シークを頼めません (曲 {})",
				slot.track.0
			)));
		}
		Ok(position)
	}

	/// 今の曲と準備した曲の音量を変える。終わった曲は無視する。
	///
	/// # エラー
	/// どちらかが失敗したら最初のエラー。片方が失敗しても、もう片方には反映する
	async fn set_volume(&mut self, volume: f32) -> Result<(), AudioError> {
		let mut first_error = None;
		for slot in [&self.current, &self.preloaded].into_iter().flatten() {
			if let Err(error) = ignore_finished(slot.handle.set_volume(volume)) {
				first_error.get_or_insert(error);
			}
		}
		first_error.map_or(Ok(()), Err)
	}

	/// 今の曲の位置 (`get_info().position`)。
	///
	/// - 曲が無ければ 0
	/// - 曲が終わっていれば、終わったときの位置 (失敗の後の再開に使う)
	/// - `play` の `start_at` のシークが終わるまでは、`start_at` より前を返さない (`TrackGate::observe_position`)
	/// - 切断している間も進む (発見 K)。実際に送った位置より先になりうる
	/// - 曲が終わっている (状態が終わり、または曲がもう無い) のに終わりのイベントを送っていなければ、
	///   2 回続けて見たところで終わりのイベントを送る (`TrackGate::observe_done`)。曲のハンドラが消えて
	///   終わりが届かず、アクターが再生中のまま止まるのを防ぐ。アクターは位置の定期的な保存でこれを呼ぶ
	///
	/// # エラー
	/// - 接続が切れている間は待たずに `NotConnected` (Songbird が曲への命令を処理せず、上限まで止まるため)
	/// - ミキサーが入力の取得の待ちで止まっていれば、`INPUT_STALL_GRACE` の後に `Failed`。
	///   止まったミキサーは問い合わせに答えず、時間切れにすると切断として回復が始まるため
	async fn position(&self) -> Result<Duration, AudioError> {
		let Some(slot) = &self.current else {
			return Ok(Duration::ZERO);
		};
		if !self.sink.link_up() {
			return Err(AudioError::NotConnected);
		}
		let handle = slot.handle.clone();
		let gate = Arc::clone(&slot.gate);
		let activity = slot.activity.clone();
		let track = slot.track;
		let sink = self.sink.clone();
		bounded(self.call_timeout(), async move {
			let info = tokio::select! {
				info = handle.get_info() => info,
				() = activity.wait_stalled(INPUT_STALL_GRACE) => {
					return Err(AudioError::Failed(format!(
						"入力の取得を待っているため位置を得られません (曲 {})",
						track.0
					)));
				}
			};
			match info {
				Ok(info) => {
					if info.playing.is_done() {
						let error = match &info.playing {
							PlayMode::Errored(error) => Some(error.to_string()),
							_ => None,
						};
						gate.record_position(info.position);
						emit_missed_end(&sink, &gate, error.as_deref());
					}
					Ok(gate.observe_position(info.position))
				}
				Err(ControlError::Finished) => {
					emit_missed_end(&sink, &gate, None);
					gate.last_position()
						.map(|last| gate.observe_position(last))
						.ok_or_else(|| control_error(ControlError::Finished))
				}
				Err(error) => Err(control_error(error)),
			}
		})
		.await
	}

	/// 同じ Call のまま別のボイスチャンネルへ移る。上限は `join_timeout`。
	///
	/// - 参加を頼む前に、今のチャンネルを移動先にする。Discord が前のチャンネルの接続を 4022 で閉じても、
	///   `CoreHandler` が前のチャンネルの終わりとして切断を送らない (送ると回復が走り、音が途切れる)
	/// - 参加に失敗したら今のチャンネルを戻し、送らなかった切断があれば `Lost` として送る
	///   (前のチャンネルの接続はもう無いため、アクターの回復に任せる)。時間切れはアクターが切断として扱うため送らない
	///
	/// # 引数
	/// - `channel`: 移動先のボイスチャンネル
	///
	/// # エラー
	/// manager が無ければ `NotConnected`、参加の失敗は `Connect`、時間切れは `Timeout`
	///
	/// # 呼び出し例
	/// ```ignore
	/// session.move_to(target).await?;
	/// ```
	async fn move_to(&mut self, channel: ChannelId) -> Result<(), AudioError> {
		let Some(manager) = self.manager.clone() else {
			return Err(AudioError::NotConnected);
		};
		let guild = self.guild;
		// 前の移動で送らなかった切断の記録は、この移動に持ち込まない
		self.sink.take_held_disconnect();
		let previous = self.sink.voice_channel();
		self.sink.set_voice_channel(channel.get());
		let result = bounded(self.join_timeout(), async move {
			manager
				.join(guild, channel)
				.await
				.map(|_| ())
				.map_err(|error| AudioError::Connect(error.to_string()))
		})
		.await;
		if let Err(error) = &result {
			self.sink.set_voice_channel(previous);
			if self.sink.take_held_disconnect() && !matches!(error, AudioError::Timeout) {
				tracing::warn!(
					guild = guild.get(),
					%error,
					"移動に失敗し、前のチャンネルの接続も終わっているため、切断として知らせます"
				);
				self.sink.emit(AudioEvent::Disconnected {
					reason: DisconnectKind::Lost,
				});
			}
		}
		result
	}

	/// 切断する。この切断ではイベントを送らない。
	///
	/// - 最初に印を閉じ、自分の曲 (今の曲と準備した曲) を止める
	/// - まだ Call の持ち主なら: `Call::stop` (`leave` はトラックを止めないため) → 接続のイベントを外す
	///   → `Songbird::remove`。途中で失敗しても `remove` までは試み、最初のエラーを返す
	/// - `remove` の前に、チャンネルに居たなら退出の知らせの待ちの印を付ける (`LeaveWatch::mark_leaving`)。
	///   続けて参加するとき (`?rejoin` など)、遅れて届く退出の知らせで参加が取り消されないように
	/// - 持ち主でなければ (同じサーバーの新しいセッションが接続を始めていれば) Call に触れない。
	///   同じ Call を新しいセッションが使っているため
	/// - 持ち主の確認から `remove` の終わりまで持ち主の記録をロックし、新しい接続はその後に始まる
	async fn disconnect(mut self: Box<Self>) -> Result<(), AudioError> {
		self.sink.close();
		for slot in [self.current.take(), self.preloaded.take()]
			.into_iter()
			.flatten()
		{
			slot.discard();
		}
		let mut owner_guard = match &self.owner {
			Some((owners, serial)) => {
				let guard = owners.lock(self.guild).await;
				if *guard != *serial {
					tracing::info!(
						guild = self.guild.get(),
						"新しいセッションが Call を使っているため、Call に触れずに退出します"
					);
					return Ok(());
				}
				Some(guard)
			}
			None => None,
		};
		let stopped = self
			.with_call(|call| {
				call.stop();
				call.remove_all_global_events();
				call.current_channel().is_some()
			})
			.await;
		let removed = match &self.manager {
			Some(manager) => {
				// チャンネルに居たなら (Call のロックが時間切れで分からないときも)、退出の知らせが後から届く。
				// 次の参加がそれを待てるよう、送る前に印を付ける
				if !matches!(stopped, Ok(false)) {
					self.leaves.mark_leaving(self.guild);
				}
				let manager = Arc::clone(manager);
				let guild = self.guild;
				bounded(self.call_timeout(), async move {
					match manager.remove(guild).await {
						Ok(()) | Err(songbird::error::JoinError::NoCall) => Ok(()),
						Err(error) => Err(AudioError::Failed(error.to_string())),
					}
				})
				.await
			}
			None => Ok(()),
		};
		if let Some(guard) = owner_guard.as_mut() {
			**guard = NO_OWNER;
		}
		stopped.map(|_| ()).and(removed)
	}

	/// DAVE の送信の統計。Call がロック中なら前の値を返す。
	fn health(&self) -> VoiceHealth {
		self.read_health()
	}

	/// 今の曲の入力の読み取りが `INPUT_STALL_GRACE` 以上続いていれば、取得を待って止まっているとみなす。
	fn input_waiting(&self) -> bool {
		self.current.as_ref().is_some_and(|slot| {
			slot.activity
				.reading_for()
				.is_some_and(|reading| reading >= INPUT_STALL_GRACE)
		})
	}

	/// 接続からアクターが受け取るまでに積んだイベントを送り始める (`EventSink::arm`)。
	fn activate(&mut self) {
		self.sink.arm();
	}
}

impl Drop for SongbirdSession {
	/// 破棄されたセッションのイベントを送らず、残った曲を止めて取得を取り消す。
	///
	/// - 通常は `disconnect` が曲を取り出した後のため、何もしない
	fn drop(&mut self) {
		self.sink.close();
		for slot in [self.current.take(), self.preloaded.take()]
			.into_iter()
			.flatten()
		{
			slot.discard();
		}
	}
}

/// 持ち主がいないことを表すセッションの通し番号。
const NO_OWNER: u64 = 0;
/// 参加の間に同じサーバーの新しい接続が始まり、この接続を諦めたときのエラーの文言。
const SUPERSEDED_CONNECT: &str = "新しい接続が始まったため、この接続を諦めました";

/// サーバーごとの Call の持ち主 (セッションの通し番号) の記録。
///
/// - Songbird の Call はサーバーに 1 つで、同じサーバーのセッションはそれを共有する。
///   古いセッションの `disconnect` が新しいセッションの Call を止めたり消したりしないよう、
///   最後に接続を始めたセッションだけを持ち主とする
/// - サーバーごとに非同期のロックを持つ。持ち主の確認と Call の後始末をまとめて行うため
///
/// 呼び出し方:
/// ```ignore
/// let owners = CallOwners::default();
/// let serial = owners.claim(guild).await;
/// assert!(owners.is_owner(guild, serial).await);
/// ```
#[derive(Default)]
pub struct CallOwners {
	last_serial: AtomicU64,
	guilds: std::sync::Mutex<HashMap<GuildId, Arc<Mutex<u64>>>>,
}

impl CallOwners {
	/// サーバーの持ち主の欄を返す。無ければ作る。
	fn entry(&self, guild: GuildId) -> Arc<Mutex<u64>> {
		let mut guilds = self
			.guilds
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		Arc::clone(
			guilds
				.entry(guild)
				.or_insert_with(|| Arc::new(Mutex::new(NO_OWNER))),
		)
	}

	/// サーバーの持ち主の欄をロックする。後始末の間、新しい持ち主を待たせる。
	///
	/// # 例
	/// `let mut guard = owners.lock(guild).await; if *guard == serial { ... }`
	async fn lock(&self, guild: GuildId) -> OwnedMutexGuard<u64> {
		self.entry(guild).lock_owned().await
	}

	/// 新しい通し番号を払い出し、サーバーの持ち主にする。接続を始めるときに呼ぶ。
	///
	/// - 前の持ち主の後始末 (`disconnect` の `remove`) が進行中なら、その終わりを待つ
	///
	/// # 戻り値
	/// このセッションの通し番号 (0 にはならない)
	///
	/// # 例
	/// `let serial = owners.claim(guild).await;`
	pub async fn claim(&self, guild: GuildId) -> u64 {
		let serial = self.last_serial.fetch_add(1, Ordering::SeqCst) + 1;
		*self.lock(guild).await = serial;
		serial
	}

	/// `serial` が今のサーバーの持ち主か。
	///
	/// # 例
	/// `if owners.is_owner(guild, serial).await { ... }`
	pub async fn is_owner(&self, guild: GuildId, serial: u64) -> bool {
		*self.lock(guild).await == serial
	}

	/// `serial` が持ち主なら手放す。持ち主でなければ何もしない。
	///
	/// # 戻り値
	/// 手放したら true
	///
	/// # 例
	/// `owners.release(guild, serial).await;`
	pub async fn release(&self, guild: GuildId, serial: u64) -> bool {
		let mut guard = self.lock(guild).await;
		let owned = *guard == serial;
		if owned {
			*guard = NO_OWNER;
		}
		owned
	}
}

/// Songbird による `AudioBackend`。
///
/// 呼び出し方:
/// ```ignore
/// let backend = SongbirdBackend::new(manager, inputs, config.voice.clone(), Duration::from_secs(5));
/// let session = backend.connect(guild, channel, tx).await?;
/// ```
pub struct SongbirdBackend {
	/// 参加・Call の削除に使う Songbird の操作
	port: Arc<dyn CallPort>,
	inputs: Arc<InputFactory>,
	/// 呼び出しの上限時間 (`call`、`join`)。アクターの外側の上限と同じ設定から導く
	limits: VoiceLimits,
	track_ids: Arc<AtomicU64>,
	event_send_timeout: Duration,
	owners: Arc<CallOwners>,
	/// 退出の知らせの待ちの印。Gateway の受信 (`run_shard`) と共有する
	leaves: Arc<LeaveWatch>,
	/// 接続の待ちの間に取り始めた最初のチャンクの預かり (`warm_up` が預け、セッションが入力を作るときに取り出す)
	first_chunks: Arc<FirstChunks>,
}

impl SongbirdBackend {
	/// バックエンドを作る。
	///
	/// # 引数
	/// - `manager`: Gateway のイベントを受けている Songbird
	/// - `inputs`: 入力を作る口
	/// - `voice`: タイムアウトの設定
	/// - `event_send_timeout`: イベント 1 件の送信を待つ上限
	///
	/// # 例
	/// `let backend = SongbirdBackend::new(manager, inputs, config.voice.clone(), timeout);`
	pub fn new(
		manager: Arc<Songbird>,
		inputs: Arc<InputFactory>,
		voice: VoiceConfig,
		event_send_timeout: Duration,
	) -> Self {
		Self::with_port(
			Arc::new(SongbirdPort::new(manager)),
			inputs,
			voice,
			event_send_timeout,
		)
	}

	/// Songbird の操作の口を指定してバックエンドを作る。試験は口を差し替える。
	///
	/// # 引数
	/// - `port`: 参加・Call の削除に使う口
	/// - `inputs`: 入力を作る口
	/// - `voice`: タイムアウトの設定
	/// - `event_send_timeout`: イベント 1 件の送信を待つ上限
	///
	/// # 例
	/// `let backend = SongbirdBackend::with_port(Arc::new(SongbirdPort::new(manager)), inputs, voice, timeout);`
	pub fn with_port(
		port: Arc<dyn CallPort>,
		inputs: Arc<InputFactory>,
		voice: VoiceConfig,
		event_send_timeout: Duration,
	) -> Self {
		Self {
			port,
			inputs,
			limits: VoiceLimits::new(&voice),
			track_ids: Arc::new(AtomicU64::new(FIRST_TRACK_ID)),
			event_send_timeout,
			owners: Arc::new(CallOwners::default()),
			leaves: Arc::new(LeaveWatch::disabled()),
			first_chunks: Arc::new(FirstChunks::default()),
		}
	}

	/// 接続の待ちの間に取り始めた最初のチャンクの預かりを返す。試験と診断のためのもの。
	///
	/// # 例
	/// `assert_eq!(backend.first_chunks().len(), 1);`
	#[doc(hidden)]
	pub fn first_chunks(&self) -> &Arc<FirstChunks> {
		&self.first_chunks
	}

	/// 退出の知らせの見張りを差し替える。本番は Gateway の受信 (`run_shard`) と同じものを渡す。
	///
	/// - 差し替えない (`new` のまま) と、参加の前に退出の知らせを待たない
	///
	/// # 引数
	/// - `leaves`: 退出の知らせの見張り
	///
	/// # 戻り値
	/// 差し替えたバックエンド
	///
	/// # 例
	/// `let backend = SongbirdBackend::new(manager, inputs, voice, timeout).with_leave_watch(Arc::clone(&leaves));`
	pub fn with_leave_watch(mut self, leaves: Arc<LeaveWatch>) -> Self {
		self.leaves = leaves;
		self
	}

	/// 失敗した接続の Call を消す。失敗はログに残すだけ。
	///
	/// - `serial` がもう持ち主でなければ (新しい接続が始まっていれば) 消さない
	async fn discard_call(&self, guild: GuildId, serial: u64) {
		let guard = self.owners.lock(guild).await;
		if *guard != serial {
			return;
		}
		self.remove_owned_call(guild, guard).await;
	}

	/// 持ち主として Call を消し、持ち主の記録を空にする。失敗はログに残すだけ。
	///
	/// - 呼び出し側は持ち主の記録をロックし、自分が持ち主であることを確かめてから渡す
	/// - 削除の終わりまでロックを持ち、新しい接続はその後に参加する
	///
	/// # 引数
	/// - `guild`: サーバー
	/// - `guard`: 持ち主の記録のロック (自分が持ち主であること)
	///
	/// # 例
	/// `self.remove_owned_call(guild, guard).await;`
	async fn remove_owned_call(&self, guild: GuildId, mut guard: OwnedMutexGuard<u64>) {
		*guard = NO_OWNER;
		// 参加に失敗しても Discord では入れていることがあり (Songbird が参加を取り消した後に入った知らせが届く)、
		// 退出の知らせが後から届きうる。チャンネルの有無を Call から確かめられないため、常に印を付ける
		self.leaves.mark_leaving(guild);
		let limit = self.limits.call();
		match timeout(limit, self.port.remove(guild)).await {
			Ok(Ok(())) | Ok(Err(songbird::error::JoinError::NoCall)) => {}
			Ok(Err(error)) => {
				tracing::warn!(guild = guild.get(), %error, "接続に失敗した Call を消せません")
			}
			Err(_) => tracing::warn!(
				guild = guild.get(),
				"接続に失敗した Call の削除が時間切れです"
			),
		}
	}
}

#[async_trait]
impl AudioBackend for SongbirdBackend {
	/// ボイスチャンネルへ参加し、セッションを作る。
	///
	/// - 参加の前に Call の持ち主になる (`CallOwners::claim`)。前のセッションの `disconnect` は以後 Call に触れない
	/// - 前の接続の退出の知らせを待ってから参加する (`LeaveWatch::wait_left`、上限は `VoiceLimits::leave_confirm`)。
	///   Songbird は参加の途中にチャンネルの無い知らせを受けると、管理者による切断として参加を取り消すため
	/// - 参加の前に、前の接続の残りのトラックとイベントを消してから、接続・切断・再接続のイベントを登録する。
	///   参加の完了の直後の音声の接続の切断 (ドライバーの側だけの切断) も、ハンドラに届く
	/// - 参加の上限は `VoiceLimits::join`。失敗したら Call を消す (Songbird は失敗でも Call を残す)
	/// - 参加の後に Call のチャンネルを確かめる (Gateway の側の移動・切断の取りこぼしの備え)。
	///   どこにも居なければ切断 (`Lost`) を、セッションの今のチャンネルと別のチャンネルに居れば移動 (`Moved`) を送る。
	///   イベントはアクターがセッションを受け取る (`VoiceSession::activate`) まで送らずに積む
	/// - Call の操作 (止める、イベントの付け替え、失敗の後の削除) は、持ち主の記録をロックし、
	///   まだ持ち主のときだけ行う。参加の間に同じサーバーの新しい接続が始まっていれば、Call に触れずに失敗を返す
	///   (古い接続が新しいセッションの曲を止め、ハンドラを消さないように)。
	///   ロックを持つのは持ち主の確かめと Call の操作の間だけで、他の持ち主の後始末は持ち主でないためすぐ終わる
	///
	/// # エラー
	/// 参加の失敗は `Connect`、時間切れは `Timeout`
	async fn connect(
		&self,
		guild: GuildId,
		channel: ChannelId,
		events: mpsc::Sender<GuildMessage>,
	) -> Result<Box<dyn VoiceSession>, AudioError> {
		let serial = self.owners.claim(guild).await;
		// 前の接続の退出の知らせが参加の途中に届くと、Songbird が参加を取り消す。届くのを待ってから参加する
		match self
			.leaves
			.wait_left(guild, self.limits.leave_confirm())
			.await
		{
			LeaveWait::NotPending => {}
			LeaveWait::Confirmed { waited } => tracing::debug!(
				guild = guild.get(),
				waited_ms = waited.as_millis(),
				"退出の知らせを待ってから参加します"
			),
			LeaveWait::TimedOut => tracing::info!(
				guild = guild.get(),
				"退出の知らせが上限までに届かないため、待たずに参加します"
			),
		}
		// 待っている間に同じサーバーの新しい接続が始まっていれば、参加を送らずに諦める
		if !self.owners.is_owner(guild, serial).await {
			tracing::info!(
				guild = guild.get(),
				"退出の知らせを待つ間に新しい接続が始まったため、参加せずに諦めます"
			);
			return Err(AudioError::Connect(SUPERSEDED_CONNECT.to_owned()));
		}
		let call = self.port.call(guild);
		let sink = EventSink::deferred(guild, events, self.event_send_timeout);
		sink.set_voice_channel(channel.get());
		let observer = sink.clone();
		let weak_call = Arc::downgrade(&call);
		let lock_limit = self.limits.call();
		let session = SongbirdSession::new(
			guild,
			Arc::clone(&call),
			self.port.manager(),
			Arc::clone(&self.inputs),
			self.limits,
			Arc::clone(&self.track_ids),
			sink.clone(),
			Some((Arc::clone(&self.owners), serial)),
			Arc::clone(&self.leaves),
			Arc::clone(&self.first_chunks),
		);
		// 参加の前に接続のイベントを登録する (参加の完了の直後の切断を取りこぼさない)
		let owner = self.owners.lock(guild).await;
		if *owner != serial {
			tracing::info!(
				guild = guild.get(),
				"参加の前に新しい接続が始まったため、この接続の Call に触れずに諦めます"
			);
			return Err(AudioError::Connect(SUPERSEDED_CONNECT.to_owned()));
		}
		let registered = session
			.with_call(move |call| {
				call.stop();
				call.remove_all_global_events();
				for event in [
					CoreEvent::DriverConnect,
					CoreEvent::DriverDisconnect,
					CoreEvent::DriverReconnect,
				] {
					call.add_global_event(
						Event::Core(event),
						CoreHandler {
							sink: sink.clone(),
							call: weak_call.clone(),
							lock_limit,
						},
					);
				}
			})
			.await;
		if let Err(error) = registered {
			drop(session);
			self.remove_owned_call(guild, owner).await;
			return Err(error);
		}
		drop(owner);
		let joined = timeout(self.limits.join(), self.port.join(&call, channel)).await;
		let failure = match joined {
			Ok(Ok(())) => None,
			Ok(Err(error)) => Some(error),
			Err(_) => Some(AudioError::Timeout),
		};
		if let Some(error) = failure {
			// 積んだイベント (参加の失敗の切断など) は送らない
			drop(session);
			self.discard_call(guild, serial).await;
			return Err(error);
		}
		let owner = self.owners.lock(guild).await;
		if *owner != serial {
			tracing::info!(
				guild = guild.get(),
				"参加の間に新しい接続が始まったため、この接続の Call に触れずに諦めます"
			);
			return Err(AudioError::Connect(SUPERSEDED_CONNECT.to_owned()));
		}
		let observed = bounded(lock_limit, async {
			Ok(self.port.current_channel(&call).await)
		})
		.await;
		match observed {
			Ok(observed) => check_after_register(&observer, observed),
			Err(error) => {
				drop(session);
				self.remove_owned_call(guild, owner).await;
				return Err(error);
			}
		}
		drop(owner);
		Ok(Box::new(session))
	}

	/// 解決結果の最初のチャンクを取り始めて預ける (`InputFactory::warm_up`)。待たずに返す。
	///
	/// - 接続の後に作る入力 (`SongbirdSession::build_input`) が預けを使う
	fn warm_up(&self, stream: &ResolvedStream) {
		self.inputs.warm_up(stream, &self.first_chunks);
	}
}

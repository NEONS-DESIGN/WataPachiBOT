//! GuildActor が受け取るメッセージの型。

use std::fmt;
use std::time::Duration;

use tokio::sync::oneshot;

use crate::audio::backend::{AudioError, AudioEvent, VoiceSession};
use crate::db::playback::PlaybackState;
use crate::domain::{
	AttachmentRef, ChannelId, PlaylistMeta, ResolveError, ResolvedStream, TrackKey, TrackMeta,
	UserId,
};
use crate::guild::notifier::Notice;
use crate::guild::state::PlayerState;

/// アクターのメールボックスに届くメッセージ。
#[derive(Debug)]
pub enum GuildMessage {
	/// 利用者のコマンド。応答先などは `context` から得る。
	Command {
		command: GuildCommand,
		context: CommandContext,
	},
	/// 音声バックエンドからのイベント。
	Audio(AudioEvent),
	/// 解決の完了。`generation` が古ければアクターが捨てる。
	Resolved {
		generation: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	},
	/// ボイスチャンネルの聞き手 (Bot 以外) の人数の変化。
	VoiceMembersChanged { listeners: u32 },
	/// ギルドの設定が `?setting` で書き換えられた。アクターはキャッシュした設定を捨て、次に使うときに読み直す。
	SettingsChanged,
	/// 定期処理の合図。
	Tick(TickKind),
	/// 起動時の再生状態の復元。
	Restore(RestoreRequest),
	/// 終了の要求。処理を終えたら `done` へ送る。
	Shutdown { done: oneshot::Sender<()> },
	/// `?p` の問い合わせ (動画の解決、検索、プレイリストの一覧) の完了。アクターが起動した処理から届く。
	/// `session` が今のセッションの番号と違えば、アクターが捨てる。
	QueryResolved {
		session: u64,
		context: CommandContext,
		/// 問い合わせの種類。失敗の文言を選ぶのに使う
		kind: LookupKind,
		result: Result<QueryResult, ResolveError>,
	},
	/// ボイスチャンネルへの接続の完了。`session` が今のセッションの番号と違えば、アクターが切断して捨てる。
	Connected {
		session: u64,
		result: Result<VoiceLink, AudioError>,
	},
	/// 先読みの解決の完了。曲の切替とは無関係に、動画 ID で結果を受け取る。
	/// `session` が今のセッションの番号と違えば、アクターが捨てる。
	Prefetched {
		session: u64,
		key: TrackKey,
		result: Result<ResolvedStream, ResolveError>,
	},
	/// 管理画面の状態の読み取り。アクターの待機の時間は延ばさない。
	Snapshot {
		reply: oneshot::Sender<GuildSnapshot>,
	},
	/// 管理画面からの操作。
	Operate {
		operation: Operation,
		reply: oneshot::Sender<OpResult>,
	},
}

/// 管理画面からの操作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
	Pause,
	Resume,
	Skip,
	/// 音量を百分率で設定する
	SetVolume {
		percent: u16,
	},
	ToggleLoop,
	Shuffle,
	/// キューの曲をすべて消す (今の曲は消さない)
	ClearQueue,
	/// キューの 1 曲を行の ID で消す
	RemoveTrack {
		id: i64,
	},
	Rejoin,
	Move {
		voice: ChannelId,
	},
	Leave {
		/// 今の曲とキューを残すか。false なら `?leave` と同じく消す
		keep_queue: bool,
	},
	/// 未接続のときに参加し、残っているキューを流す
	Join {
		voice: ChannelId,
		text: ChannelId,
	},
}

/// 管理画面からの操作の結果の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpOutcome {
	/// 終わった
	Done,
	/// 受け付けた。終わりの結果は `GuildSnapshot::last_result` に出る
	Accepted,
	/// 断った、または失敗した
	Rejected,
}

/// 管理画面からの操作の結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpResult {
	pub outcome: OpOutcome,
	/// 結果の内容。文面は受け取る側が作る
	pub notice: Notice,
}

/// 受け付けた後に終わった操作の結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LateResult {
	/// 終わった UNIX 秒
	pub at: i64,
	pub ok: bool,
	pub notice: Notice,
}

/// 管理画面に出す、1 ギルドの状態の写し。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuildSnapshot {
	pub state: PlayerState,
	/// 接続中 (接続の途中を含む) のボイスチャンネル
	pub voice: Option<ChannelId>,
	/// 聞き手 (Bot 以外) の人数
	pub listeners: u32,
	/// キューを流し終えて、次の `?p` を待っているか
	pub lingering: bool,
	pub track: Option<TrackSnapshot>,
	/// 最後に終わった、時間のかかる操作の結果
	pub last_result: Option<LateResult>,
}

/// 今の曲の写し。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackSnapshot {
	pub key: TrackKey,
	pub title: String,
	pub duration_s: Option<u32>,
	/// 位置の見積もり
	pub position: Duration,
	/// 再生を始めているか。false なら準備中
	pub started: bool,
}

/// `?p` の問い合わせの種類。失敗の通知の文言を選ぶのに使う。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupKind {
	/// 動画の URL (対応外の URL を含む)
	Video,
	/// 検索語
	Search,
	/// プレイリストの URL
	Playlist,
}

/// `?p` の問い合わせの結果。
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
	/// 動画 URL。解決済みのストリームを持ち、すぐ再生するならそのまま使う。
	Video(ResolvedStream),
	/// 検索の先頭の 1 件。
	Search(TrackMeta),
	/// プレイリストの一覧と、問い合わせた URL (カードのリンクに使う)。
	Playlist { url: String, meta: PlaylistMeta },
	/// 引数なしの `?p` の音声の添付。添付の順の解決結果 (1 つ以上)。
	Attachments(Vec<ResolvedStream>),
}

/// 接続済みの音声セッション。`GuildMessage` で運ぶための包み。
///
/// - `VoiceSession` は Debug を持たないため、ここで中身を出さない Debug を実装する
pub struct VoiceLink(pub Box<dyn VoiceSession>);

impl fmt::Debug for VoiceLink {
	/// 中身を出さずに型名だけを書く。
	///
	/// # 引数
	/// - `f`: 書き込み先
	///
	/// # 戻り値
	/// 書き込みの結果
	///
	/// # 呼び出し例
	/// ```ignore
	/// tracing::debug!(?link);
	/// ```
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("VoiceLink(..)")
	}
}

/// 利用者のコマンド。
#[derive(Debug, Clone, PartialEq)]
pub enum GuildCommand {
	Play {
		query: String,
	},
	/// 引数なしの `?p` で、そのメッセージの音声の添付 (1 つ以上、添付の順) を再生する。
	PlayAttachments {
		attachments: Vec<AttachmentRef>,
	},
	Pause,
	Resume,
	Replay,
	Skip,
	/// キュー内の位置 (1 始まり) の曲をすぐ再生する。
	PlayNow {
		index: u32,
	},
	Clear {
		range: ClearRange,
	},
	ToggleLoop,
	Shuffle,
	/// 音量を百分率で設定する。
	SetVolume {
		percent: u16,
	},
	Move,
	Rejoin,
	Leave,
}

/// 定期処理の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickKind {
	/// 再生位置の保存。
	Position,
	/// 音声接続の健全性の確認。
	Health,
	/// 一人きりのときの自動退出の判定。
	AloneTimeout,
}

/// `?clear [開始] [終了]` の範囲。番号は 1 始まりで、終了を含む。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearRange {
	/// 全件。
	All,
	/// 先頭から指定の件数。
	First(u32),
	/// 開始から終了まで (両端を含む)。
	Range { start: u32, end: u32 },
}

/// コマンドの発行元。応答の宛先と、実行者のボイスチャンネルを持つ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandContext {
	pub text_channel: ChannelId,
	pub user: UserId,
	/// 実行者が入っているボイスチャンネル。入っていなければ None。
	pub voice_channel: Option<ChannelId>,
}

/// 起動時の復元の要求。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRequest {
	/// 保存されていた再生状態。
	pub state: PlaybackState,
	/// 復元時点のボイスチャンネルの聞き手の人数。
	pub listeners: u32,
}

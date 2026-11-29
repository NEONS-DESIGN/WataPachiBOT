//! 層をまたいで共有する型。
//! - 他モジュールへの依存を持たない（twilight-model の ID 型と tokio の Instant のみ使う）
//! - ワーカーのプロトコルで受け渡す型は serde の Serialize / Deserialize を実装する

use std::borrow::Cow;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use twilight_model::id::marker::{
	AttachmentMarker, ChannelMarker, GuildMarker, MessageMarker, UserMarker,
};
use twilight_model::id::Id;
use url::Url;

/// サーバー ID。
pub type GuildId = Id<GuildMarker>;
/// チャンネル ID。
pub type ChannelId = Id<ChannelMarker>;
/// ユーザー ID。
pub type UserId = Id<UserMarker>;
/// メッセージ ID。
pub type MessageId = Id<MessageMarker>;

/// YouTube の動画 ID の長さ。
const VIDEO_ID_LEN: usize = 11;
/// 添付ファイルの識別子の接頭辞。
pub const ATTACHMENT_KEY_PREFIX: &str = "discord:";
/// 添付ファイルの識別子で、チャンネル・メッセージ・添付を区切る文字。
const ATTACHMENT_KEY_SEPARATOR: char = '/';
/// Bandcamp のホストの末尾。
const BANDCAMP_HOST_SUFFIX: &str = ".bandcamp.com";
/// Bandcamp の曲のページのパスの先頭。
const BANDCAMP_TRACK_PATH_PREFIX: &str = "/track/";

/// 曲の識別子。形で音源の種類が決まる。
///
/// - YouTube: 動画 ID (`[A-Za-z0-9_-]` の 11 文字)
/// - Bandcamp: 曲のページの URL
/// - 添付: `discord:<チャンネル>/<メッセージ>/<添付>`
/// - 直リンク: 音声ファイルの URL
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TrackKey(pub String);

/// 音源の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrackKind {
	YouTube,
	Bandcamp,
	Attachment,
	Direct,
}

/// 添付ファイルの識別子を分けた中身。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentParts {
	pub channel: ChannelId,
	pub message: MessageId,
	pub attachment: Id<AttachmentMarker>,
}

impl TrackKey {
	/// 識別子の形から音源の種類を決める。
	///
	/// - 動画 ID の形なら YouTube
	/// - `discord:` で始まれば添付
	/// - ホストが `.bandcamp.com` で終わり、パスが `/track/` で始まる URL なら Bandcamp
	/// - それ以外は直リンク
	///
	/// # 戻り値
	/// 音源の種類
	///
	/// # 例
	/// `assert_eq!(TrackKey("dQw4w9WgXcQ".into()).kind(), TrackKind::YouTube);`
	pub fn kind(&self) -> TrackKind {
		if is_video_id(&self.0) {
			return TrackKind::YouTube;
		}
		if self.0.starts_with(ATTACHMENT_KEY_PREFIX) {
			return TrackKind::Attachment;
		}
		if let Ok(url) = Url::parse(&self.0) {
			let host_matches = url
				.host_str()
				.is_some_and(|host| host.to_ascii_lowercase().ends_with(BANDCAMP_HOST_SUFFIX));
			if host_matches && url.path().starts_with(BANDCAMP_TRACK_PATH_PREFIX) {
				return TrackKind::Bandcamp;
			}
		}
		TrackKind::Direct
	}

	/// 添付ファイルの識別子を作る。
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	/// - `message`: 添付のあるメッセージ
	/// - `attachment`: 添付の ID
	///
	/// # 戻り値
	/// `discord:<チャンネル>/<メッセージ>/<添付>` の識別子
	///
	/// # 例
	/// `let key = TrackKey::attachment(Id::new(10), Id::new(20), Id::new(30));`
	pub fn attachment(
		channel: ChannelId,
		message: MessageId,
		attachment: Id<AttachmentMarker>,
	) -> Self {
		Self(format!(
			"{ATTACHMENT_KEY_PREFIX}{channel}{ATTACHMENT_KEY_SEPARATOR}{message}{ATTACHMENT_KEY_SEPARATOR}{attachment}"
		))
	}

	/// 添付ファイルの識別子を ID に分ける。
	///
	/// # 戻り値
	/// 添付の識別子で 3 つの ID が数として読めれば `Some`。それ以外は `None`
	///
	/// # 例
	/// `let parts = TrackKey("discord:1/2/3".into()).attachment_parts();`
	pub fn attachment_parts(&self) -> Option<AttachmentParts> {
		let rest = self.0.strip_prefix(ATTACHMENT_KEY_PREFIX)?;
		let mut fields = rest.split(ATTACHMENT_KEY_SEPARATOR);
		let channel = fields
			.next()?
			.parse::<u64>()
			.ok()
			.and_then(Id::new_checked)?;
		let message = fields
			.next()?
			.parse::<u64>()
			.ok()
			.and_then(Id::new_checked)?;
		let attachment = fields
			.next()?
			.parse::<u64>()
			.ok()
			.and_then(Id::new_checked)?;
		if fields.next().is_some() {
			return None;
		}
		Some(AttachmentParts {
			channel,
			message,
			attachment,
		})
	}

	/// ログに出す名前を返す。
	///
	/// 直リンクと Bandcamp の URL は、署名などを含みうるクエリと断片を落とす。
	/// 解釈できない文字列や、YouTube・添付の識別子はそのまま返す。
	///
	/// # 例
	/// `tracing::info!(key = %key.log_label(), "解決します");`
	pub fn log_label(&self) -> Cow<'_, str> {
		match self.kind() {
			TrackKind::Direct | TrackKind::Bandcamp => match Url::parse(&self.0) {
				Ok(mut url) => {
					url.set_query(None);
					url.set_fragment(None);
					Cow::Owned(url.to_string())
				}
				Err(_) => Cow::Borrowed(&self.0),
			},
			TrackKind::YouTube | TrackKind::Attachment => Cow::Borrowed(&self.0),
		}
	}
}

/// 動画 ID の形 (`[A-Za-z0-9_-]` の 11 文字) か。
///
/// # 引数
/// - `text`: 調べる文字列
///
/// # 戻り値
/// 動画 ID の形なら true
///
/// # 例
/// `assert!(is_video_id("dQw4w9WgXcQ"));`
pub fn is_video_id(text: &str) -> bool {
	text.len() == VIDEO_ID_LEN
		&& text
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// 題名の最大の文字数。
pub(crate) const MAX_TITLE_CHARS: usize = 200;
/// 題名から除く、表示を偽れる不可視の文字の範囲 (両端を含む)。
///
/// - ソフトハイフン、アラビア文字の印、モンゴル文字の異体字選択子
/// - 幅のない文字と方向の印、行と段落の区切りと双方向の埋め込み・上書き
/// - 語の結合子と不可視の演算子、双方向の分離と廃止された書式文字
/// - 異体字選択子、BOM、タグ文字
const HIDDEN_CHAR_RANGES: [(char, char); 10] = [
	('\u{00AD}', '\u{00AD}'),
	('\u{061C}', '\u{061C}'),
	('\u{180B}', '\u{180E}'),
	('\u{200B}', '\u{200F}'),
	('\u{2028}', '\u{202E}'),
	('\u{2060}', '\u{2064}'),
	('\u{2066}', '\u{206F}'),
	('\u{FE00}', '\u{FE0F}'),
	('\u{FEFF}', '\u{FEFF}'),
	('\u{E0000}', '\u{E007F}'),
];

/// 表示を偽れる、題名から除く文字か。
///
/// # 引数
/// - `c`: 調べる文字
///
/// # 戻り値
/// 制御文字か `HIDDEN_CHAR_RANGES` のどれかに入れば true
///
/// # 例
/// `assert!(is_hidden_char('\u{202E}'));`
fn is_hidden_char(c: char) -> bool {
	c.is_control()
		|| HIDDEN_CHAR_RANGES
			.iter()
			.any(|(low, high)| (*low..=*high).contains(&c))
}

/// 外から来た題名を表示に使える形にする。
///
/// - 制御文字と表示を偽る不可視の文字を除く
/// - 空白の連続を 1 つにまとめ、前後の空白を除き、`MAX_TITLE_CHARS` 文字までに切る
///
/// # 引数
/// - `text`: ファイル名や添付の題名
///
/// # 戻り値
/// 整えた題名。空になれば None
///
/// # 例
/// `assert_eq!(sanitize_title(" a\u{202E}b   c "), Some("ab c".to_owned()));`
pub(crate) fn sanitize_title(text: &str) -> Option<String> {
	let mut cleaned = String::new();
	let mut pending_space = false;
	for c in text.chars().filter(|c| !is_hidden_char(*c)) {
		if c.is_whitespace() {
			pending_space = !cleaned.is_empty();
			continue;
		}
		if pending_space {
			cleaned.push(' ');
			pending_space = false;
		}
		cleaned.push(c);
	}
	let clamped: String = cleaned.chars().take(MAX_TITLE_CHARS).collect();
	let clamped = clamped.trim_end().to_owned();
	(!clamped.is_empty()).then_some(clamped)
}

/// 動画 1 件の軽量な情報（検索結果、プレイリストの要素）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackMeta {
	#[serde(rename = "video_id")]
	pub key: TrackKey,
	pub title: String,
	pub duration_s: Option<u32>,
	pub thumbnail: Option<String>,
}

/// プレイリストの情報。`title` はワーカーが取得できなかったとき None。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistMeta {
	pub title: Option<String>,
	pub entries: Vec<TrackMeta>,
}

/// 再生に使う音声ストリームの解決結果。
///
/// - `expires_at` は UNIX 秒。期限前に再解決する判断に使う。None は期限が不明で、
///   キャッシュせず、期限の確認を省いて 403 を受けたときの `refresh` に任せる
/// - `available_at` は UNIX 秒。YouTube は再生前の広告の秒数が過ぎるまで URL を 403 で拒むため、
///   この時刻までは取得を始めない。None は待たない
/// - `http_headers` はチャンク取得時にそのまま付ける
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedStream {
	#[serde(rename = "video_id")]
	pub key: TrackKey,
	pub title: String,
	pub duration_s: Option<u32>,
	pub url: String,
	pub http_headers: BTreeMap<String, String>,
	pub filesize: u64,
	pub format_id: String,
	pub expires_at: Option<i64>,
	pub available_at: Option<i64>,
	pub is_live: bool,
	pub protocol: String,
}

/// ワーカーが返す解決エラーの分類。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolveErrorCode {
	NotFound,
	Private,
	GeoBlocked,
	AgeRestricted,
	RateLimited,
	UnsupportedUrl,
	Internal,
	/// 添付のメッセージや添付が消えている (Bot 内で決める。ワーカーは返さない)
	AttachmentGone,
	/// 添付のあるチャンネルの履歴を読む権限が無い (Bot 内で決める)
	NoHistoryPermission,
	/// 設定で直リンクを受け付けない (Bot 内で決める)
	DirectDisabled,
	/// 音声ではない種類のファイル (Bot 内で決める)
	NotAudio,
	/// 配信元が Range に対応しない (Bot 内で決める)
	NoRange,
	/// LAN などの公開されていないアドレス (Bot 内で決める)
	Blocked,
}

/// 解決処理全体のエラー。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResolveError {
	/// ワーカーがエラーコード付きで返した。
	#[error("ワーカーのエラー: {code:?}: {message}")]
	Worker {
		code: ResolveErrorCode,
		message: String,
	},
	/// 解決がタイムアウトした。
	#[error("解決がタイムアウトしました")]
	Timeout,
	/// 処理中にワーカーのプロセスが終了した。
	#[error("ワーカーが終了しました")]
	WorkerDied,
	/// 利用できるワーカーが無い。
	#[error("利用できるワーカーがありません")]
	Unavailable,
	/// 回数制限のため、プール全体で解決を止めている。retry_at を過ぎたらやり直してよい
	#[error("YouTube の利用制限のため解決を一時停止しています")]
	Paused { retry_at: tokio::time::Instant },
}

/// 解決要求の優先度。Interactive はユーザー操作、Prefetch は先読み。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Priority {
	Interactive,
	Prefetch,
}

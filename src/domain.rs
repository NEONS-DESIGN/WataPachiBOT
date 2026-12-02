//! 層をまたいで共有する型。
//! - 他モジュールへの依存を持たない（twilight-model の ID 型と添付の型、tokio の Instant のみ使う）。
//!   例外は `ResolvedStream::hls` の断片の目録 (`audio::hls::HlsIndex`) で、直列化せずに持ち回るだけ
//! - ワーカーのプロトコルで受け渡す型は serde の Serialize / Deserialize を実装する

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use twilight_model::channel::Attachment;
use twilight_model::id::marker::{
	AttachmentMarker, ChannelMarker, GuildMarker, MessageMarker, UserMarker,
};
use twilight_model::id::Id;
use url::Url;

use crate::audio::hls::HlsIndex;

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
/// 動画とプレイリストのページを持つ YouTube のホスト (小文字)。
pub const YOUTUBE_HOSTS: [&str; 4] = [
	"youtube.com",
	"www.youtube.com",
	"m.youtube.com",
	"music.youtube.com",
];
/// YouTube の短縮 URL のホスト。パスの先頭が動画 ID。
pub const YOUTUBE_SHORT_HOST: &str = "youtu.be";
/// Bandcamp のホストの末尾。
const BANDCAMP_HOST_SUFFIX: &str = ".bandcamp.com";
/// Bandcamp の曲のページのパスの先頭。
const BANDCAMP_TRACK_PATH_PREFIX: &str = "/track/";
/// ニコニコ動画の動画の識別子の接頭辞。後ろが動画 ID。
pub const NICONICO_WATCH_PREFIX: &str = "https://www.nicovideo.jp/watch/";
/// ニコニコ動画のマイリストの URL の接頭辞。後ろが番号。
pub const NICONICO_MYLIST_PREFIX: &str = "https://www.nicovideo.jp/mylist/";
/// ニコニコ動画の動画 ID の接頭辞 (小文字)。後ろに 1 桁以上の数字が続く。
const NICONICO_ID_PREFIXES: [&str; 3] = ["sm", "so", "nm"];
/// SoundCloud の曲とプレイリストのページのホスト (識別子の正規形)。
pub const SOUNDCLOUD_HOST: &str = "soundcloud.com";
/// SoundCloud の曲の番号つきの URL (プレイリストの要素) のホスト。
pub const SOUNDCLOUD_API_HOST: &str = "api-v2.soundcloud.com";
/// SoundCloud の短縮リンクのホスト。
pub const SOUNDCLOUD_SHORT_HOST: &str = "on.soundcloud.com";
/// SoundCloud の限定公開の曲を示すクエリの名前。
pub const SOUNDCLOUD_SECRET_QUERY: &str = "secret_token";
/// SoundCloud のページのパスの先頭の区間として、利用者の名前にならない予約語。
pub const SOUNDCLOUD_RESERVED: [&str; 12] = [
	"sets",
	"tracks",
	"albums",
	"reposts",
	"likes",
	"spotlight",
	"comments",
	"stations",
	"discover",
	"you",
	"upload",
	"search",
];
/// ログに出すとき、限定公開のトークンの代わりに置く文字列。
const SOUNDCLOUD_MASK: &str = "***";
/// SoundCloud の番号つきの曲の URL のパスの先頭の区間。
pub const SOUNDCLOUD_API_TRACKS_SEGMENT: &str = "tracks";
/// SoundCloud の限定公開の URL で、パスの最後の区間の接頭辞。
pub const SOUNDCLOUD_PRIVATE_SEGMENT_PREFIX: &str = "s-";
/// SoundCloud のページの曲のパスの区間の数 (`/<利用者>/<曲>`)。
const SOUNDCLOUD_TRACK_SEGMENTS: usize = 2;
/// SoundCloud の限定公開の曲のパスの区間の数 (`/<利用者>/<曲>/s-<トークン>`)。
const SOUNDCLOUD_PRIVATE_TRACK_SEGMENTS: usize = SOUNDCLOUD_TRACK_SEGMENTS + 1;
/// 音声と見なす `Content-Type` の接頭辞。
const AUDIO_TYPE_PREFIXES: [&str; 2] = ["audio/", "video/"];
/// 音声と見なす `Content-Type` (完全一致)。
const AUDIO_TYPES: [&str; 1] = ["application/ogg"];
/// 型が汎用のため中身や拡張子で判定する `Content-Type`。
const GENERIC_TYPE: &str = "application/octet-stream";
/// 型が分からない添付を音声と見なすファイルの拡張子 (小文字)。
const AUDIO_EXTENSIONS: [&str; 12] = [
	"mp3", "m4a", "mp4", "aac", "flac", "wav", "ogg", "oga", "opus", "webm", "mka", "mkv",
];
/// 添付の解決結果の `format_id`。
const ATTACHMENT_FORMAT_ID: &str = "discord";
/// 添付の解決結果の `protocol`。
const ATTACHMENT_PROTOCOL: &str = "https";
/// Discord の CDN の URL で、期限を 16 進の UNIX 秒で持つクエリの名前。
const DISCORD_EXPIRY_PARAM: &str = "ex";
/// `DISCORD_EXPIRY_PARAM` の値の基数。
const DISCORD_EXPIRY_RADIX: u32 = 16;

/// 曲の識別子。形で音源の種類が決まる。
///
/// - YouTube: 動画 ID (`[A-Za-z0-9_-]` の 11 文字)
/// - SoundCloud: 曲のページの URL、または `api-v2.soundcloud.com/tracks/<番号>` の URL
/// - Bandcamp: 曲のページの URL
/// - ニコニコ動画: `https://www.nicovideo.jp/watch/<動画 ID>`
/// - 添付: `discord:<チャンネル>/<メッセージ>/<添付>`
/// - 直リンク: 音声ファイルの URL
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TrackKey(pub String);

/// 音源の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrackKind {
	YouTube,
	SoundCloud,
	Bandcamp,
	Niconico,
	Attachment,
	Direct,
}

impl TrackKind {
	/// 利用者の渡したファイル (Discord の添付と音声ファイルの直リンク) か。
	///
	/// - このファイルはワーカーと yt-dlp を通さず (PipeInput にしない)、LAN などのアドレスを断る
	///   Client で取得する
	///
	/// # 戻り値
	/// `Attachment` と `Direct` なら true
	///
	/// # 例
	/// `assert!(TrackKind::Direct.is_user_file());`
	pub fn is_user_file(self) -> bool {
		matches!(self, Self::Attachment | Self::Direct)
	}

	/// 解決で HLS の断片の目録を作る音源 (SoundCloud とニコニコ動画) か。
	///
	/// - この音源の曲は、目録があれば `HlsRequest` で流し、目録が無ければ PipeInput で流す。
	///   PipeInput で流すときの取り直しは目録を作らない (`Resolver::refresh_without_index`)
	///
	/// # 戻り値
	/// `SoundCloud` と `Niconico` なら true
	///
	/// # 例
	/// `assert!(TrackKind::Niconico.builds_hls_index());`
	pub fn builds_hls_index(self) -> bool {
		matches!(self, Self::SoundCloud | Self::Niconico)
	}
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
	/// - `https://www.nicovideo.jp/watch/` の後ろが動画 ID だけなら ニコニコ動画 (URL の解析はしない)
	/// - ホストが `soundcloud.com` で曲のページの形 (2 区間、または 3 区間で 3 つ目が `s-` で始まる)、
	///   または `api-v2.soundcloud.com` で `/tracks/<数字>` の形なら SoundCloud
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
		if self
			.0
			.strip_prefix(NICONICO_WATCH_PREFIX)
			.is_some_and(is_niconico_video_id)
		{
			return TrackKind::Niconico;
		}
		if let Ok(url) = Url::parse(&self.0) {
			if is_soundcloud_track_url(&url) {
				return TrackKind::SoundCloud;
			}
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
	/// 直リンクと Bandcamp と SoundCloud の URL は、署名などを含みうるクエリと断片を落とす。
	/// SoundCloud の限定公開のパスの区間 (`s-<トークン>`) は `s-***` に伏せる。
	/// 解釈できない文字列や、YouTube・添付の識別子はそのまま返す。
	///
	/// # 例
	/// `tracing::info!(key = %key.log_label(), "解決します");`
	pub fn log_label(&self) -> Cow<'_, str> {
		let kind = self.kind();
		match kind {
			TrackKind::Direct
			| TrackKind::Bandcamp
			| TrackKind::SoundCloud
			| TrackKind::Niconico => match Url::parse(&self.0) {
				Ok(mut url) => {
					url.set_query(None);
					url.set_fragment(None);
					if kind == TrackKind::SoundCloud {
						mask_soundcloud_private_segment(&mut url);
					}
					Cow::Owned(url.to_string())
				}
				Err(_) => Cow::Borrowed(&self.0),
			},
			TrackKind::YouTube | TrackKind::Attachment => Cow::Borrowed(&self.0),
		}
	}
}

/// ニコニコ動画の動画 ID の形か。
///
/// - `sm`・`so`・`nm` のどれかの後ろに 1 桁以上の ASCII の数字が続く形だけを受ける (小文字のみ)
///
/// # 引数
/// - `id`: 調べる文字列
///
/// # 戻り値
/// 動画 ID の形なら true
///
/// # 例
/// `assert!(is_niconico_video_id("sm9"));`
pub fn is_niconico_video_id(id: &str) -> bool {
	NICONICO_ID_PREFIXES.iter().any(|prefix| {
		id.strip_prefix(prefix)
			.is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
	})
}

/// URL のパスを区間に分ける (SoundCloud とニコニコ動画で使う)。末尾の `/` による空の区間は除く。
///
/// # 引数
/// - `url`: 解釈済みの URL
///
/// # 戻り値
/// パスの区間。パスを持てない URL なら空
///
/// # 例
/// `assert_eq!(url_path_segments(&url), vec!["forss", "flickermood"]);`
pub fn url_path_segments(url: &Url) -> Vec<&str> {
	let mut segments: Vec<&str> = url.path_segments().map_or_else(Vec::new, Iterator::collect);
	if segments.last().is_some_and(|last| last.is_empty()) {
		segments.pop();
	}
	segments
}

/// SoundCloud のパスの区間として使える名前か。
///
/// - ASCII の英数字、`_`、`-` だけでできた、空でない文字列 (`.`、`%`、`:` などは受けない)
///
/// # 引数
/// - `segment`: パスの区間
///
/// # 戻り値
/// 使える名前なら true
///
/// # 例
/// `assert!(is_soundcloud_name("flicker-mood_1"));`
pub fn is_soundcloud_name(segment: &str) -> bool {
	!segment.is_empty()
		&& segment
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// SoundCloud の限定公開のパスの区間 (`s-<トークン>`) か。
///
/// # 引数
/// - `segment`: パスの区間
///
/// # 戻り値
/// `s-` の後ろが名前として使える (空でない) なら true
///
/// # 例
/// `assert!(is_soundcloud_private_segment("s-AbC123"));`
pub fn is_soundcloud_private_segment(segment: &str) -> bool {
	segment
		.strip_prefix(SOUNDCLOUD_PRIVATE_SEGMENT_PREFIX)
		.is_some_and(is_soundcloud_name)
}

/// SoundCloud のページのパスの区間が、曲の形か。
///
/// - 2 区間 (`<利用者>/<曲>`)、または 3 区間で 3 つ目が `s-<トークン>` (限定公開の曲)
/// - 先頭の区間と 2 つ目の区間が `is_soundcloud_name` を満たし、予約語でない
///
/// # 引数
/// - `segments`: パスの区間 (空の区間を含まない)
///
/// # 戻り値
/// 曲のページの形なら true
///
/// # 例
/// `assert!(is_soundcloud_track_segments(&["forss", "flickermood"]));`
pub fn is_soundcloud_track_segments(segments: &[&str]) -> bool {
	let shape_ok = match segments.len() {
		SOUNDCLOUD_TRACK_SEGMENTS => true,
		SOUNDCLOUD_PRIVATE_TRACK_SEGMENTS => {
			is_soundcloud_private_segment(segments[SOUNDCLOUD_TRACK_SEGMENTS])
		}
		_ => false,
	};
	// 利用者と曲の名前の区間 (限定公開の区間の前まで)
	shape_ok
		&& segments
			.iter()
			.take(SOUNDCLOUD_TRACK_SEGMENTS)
			.all(|segment| is_soundcloud_name(segment))
		&& !SOUNDCLOUD_RESERVED.contains(&segments[0])
		&& !SOUNDCLOUD_RESERVED.contains(&segments[1])
}

/// SoundCloud の番号つきの曲の URL のパスの区間が、`tracks/<数字>` の形か。
///
/// # 引数
/// - `segments`: パスの区間 (空の区間を含まない)
///
/// # 戻り値
/// 形が合えば true
///
/// # 例
/// `assert!(is_soundcloud_api_segments(&["tracks", "1378971022"]));`
pub fn is_soundcloud_api_segments(segments: &[&str]) -> bool {
	matches!(segments, [first, id]
		if *first == SOUNDCLOUD_API_TRACKS_SEGMENT
			&& !id.is_empty()
			&& id.bytes().all(|byte| byte.is_ascii_digit()))
}

/// 曲の識別子の URL が SoundCloud の曲の形か (ホストは小文字の正規形だけを見る)。
///
/// # 引数
/// - `url`: 識別子を解釈した URL
///
/// # 戻り値
/// SoundCloud の曲なら true
fn is_soundcloud_track_url(url: &Url) -> bool {
	let segments = url_path_segments(url);
	match url.host_str() {
		Some(SOUNDCLOUD_HOST) => is_soundcloud_track_segments(&segments),
		Some(SOUNDCLOUD_API_HOST) => is_soundcloud_api_segments(&segments),
		_ => false,
	}
}

/// URL のパスの限定公開の区間 (`s-<トークン>`) を `s-***` に置き換える。
///
/// # 引数
/// - `url`: 書き換える URL (ログに出す前のもの)
///
/// # 例
/// `mask_soundcloud_private_segment(&mut url);`
fn mask_soundcloud_private_segment(url: &mut Url) {
	let masked: Vec<String> = url_path_segments(url)
		.into_iter()
		.map(|segment| {
			if is_soundcloud_private_segment(segment) {
				format!("{SOUNDCLOUD_PRIVATE_SEGMENT_PREFIX}{SOUNDCLOUD_MASK}")
			} else {
				segment.to_owned()
			}
		})
		.collect();
	url.set_path(&masked.join("/"));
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

/// YouTube のホスト (`YOUTUBE_HOSTS` と短縮 URL のホスト) か。大文字と小文字は区別しない。
///
/// # 引数
/// - `host`: URL のホスト名
///
/// # 戻り値
/// YouTube のホストなら true
///
/// # 例
/// `assert!(is_youtube_host("youtu.be"));`
pub fn is_youtube_host(host: &str) -> bool {
	host.eq_ignore_ascii_case(YOUTUBE_SHORT_HOST)
		|| YOUTUBE_HOSTS
			.iter()
			.any(|known| host.eq_ignore_ascii_case(known))
}

/// URL のホストが YouTube のものか。
///
/// - パスや問い合わせの形は見ない (動画かプレイリストかを問わない)
/// - URL として解釈できない文字列とホストの無い URL は偽
///
/// # 引数
/// - `text`: 調べる URL
///
/// # 戻り値
/// YouTube のホストの URL なら true
///
/// # 例
/// `assert!(is_youtube_url("https://music.youtube.com/watch?v=dQw4w9WgXcQ"));`
pub fn is_youtube_url(text: &str) -> bool {
	Url::parse(text)
		.ok()
		.is_some_and(|url| url.host_str().is_some_and(is_youtube_host))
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
/// - 改行やタブなどの空白は空白として扱い、それ以外の制御文字と表示を偽る不可視の文字を除く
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
	for c in text.chars() {
		if c.is_whitespace() {
			pending_space = !cleaned.is_empty();
			continue;
		}
		if is_hidden_char(c) {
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

/// `Content-Type` の扱いの分類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeClass {
	/// 音声の型。そのまま受け付ける
	Audio,
	/// 型が無い、または汎用。中身や拡張子で判定する
	Sniff,
	/// 音声ではない型
	Other,
}

/// `Content-Type` を分類する。
///
/// - パラメータを除き、前後の空白を除いて小文字にした上で判定する
///
/// # 引数
/// - `content_type`: `Content-Type` の値 (無ければ None)
///
/// # 戻り値
/// `audio/` `video/` `application/ogg` なら Audio、型なしと `application/octet-stream` は Sniff、他は Other
///
/// # 例
/// `assert_eq!(classify_type(Some(" Audio/MPEG ; x=1")), TypeClass::Audio);`
pub fn classify_type(content_type: Option<&str>) -> TypeClass {
	let Some(value) = content_type else {
		return TypeClass::Sniff;
	};
	let essence = value
		.split(';')
		.next()
		.unwrap_or("")
		.trim()
		.to_ascii_lowercase();
	if essence.is_empty() || essence == GENERIC_TYPE {
		TypeClass::Sniff
	} else if AUDIO_TYPE_PREFIXES
		.iter()
		.any(|prefix| essence.starts_with(prefix))
		|| AUDIO_TYPES.contains(&essence.as_str())
	{
		TypeClass::Audio
	} else {
		TypeClass::Other
	}
}

/// Discord の CDN の URL の期限 (クエリの `ex`) を読む。
///
/// # 引数
/// - `url`: 添付の URL
///
/// # 戻り値
/// `ex` を 16 進の UNIX 秒として読めれば Some。URL として読めない、`ex` が無い、数でなければ None
///
/// # 例
/// `assert_eq!(discord_expiry("https://cdn.discordapp.com/a.mp3?ex=10"), Some(16));`
pub fn discord_expiry(url: &str) -> Option<i64> {
	let url = Url::parse(url).ok()?;
	let (_, value) = url
		.query_pairs()
		.find(|(name, _)| name == DISCORD_EXPIRY_PARAM)?;
	i64::from_str_radix(&value, DISCORD_EXPIRY_RADIX).ok()
}

/// Discord のメッセージの添付ファイル 1 件の、再生に要る情報。
///
/// - `title` は表示に使う題名で、添付の題名 (無ければファイル名) から不可視の文字を除いたもの。
///   どちらも空になれば None
/// - `filename` は拡張子の判定のため、Discord の値のまま持つ
/// - `url` は署名付きの CDN の URL。ログやエラーの文言に入れない (`Debug` も URL を伏せる)
#[derive(Clone, PartialEq)]
pub struct AttachmentRef {
	pub channel: ChannelId,
	pub message: MessageId,
	pub id: Id<AttachmentMarker>,
	pub filename: String,
	pub title: Option<String>,
	pub content_type: Option<String>,
	pub size: u64,
	pub url: String,
	pub duration_secs: Option<f64>,
}

impl fmt::Debug for AttachmentRef {
	/// 署名付きの URL を伏せて書く (コマンドの `Debug` がログに出ても URL を漏らさない)。
	///
	/// # 引数
	/// - `f`: 書き込み先
	///
	/// # 戻り値
	/// 書き込みの結果
	///
	/// # 例
	/// `tracing::debug!(?attachment);`
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("AttachmentRef")
			.field("channel", &self.channel)
			.field("message", &self.message)
			.field("id", &self.id)
			.field("filename", &self.filename)
			.field("title", &self.title)
			.field("content_type", &self.content_type)
			.field("size", &self.size)
			.field("url", &"<redacted>")
			.field("duration_secs", &self.duration_secs)
			.finish()
	}
}

impl AttachmentRef {
	/// twilight の添付から作る。題名はここで整える。
	///
	/// # 引数
	/// - `channel`: 添付のあるチャンネル
	/// - `message`: 添付のあるメッセージ
	/// - `attachment`: 添付
	///
	/// # 戻り値
	/// 添付の参照
	///
	/// # 例
	/// `let r = AttachmentRef::from_twilight(channel, message.id, &message.attachments[0]);`
	pub fn from_twilight(channel: ChannelId, message: MessageId, attachment: &Attachment) -> Self {
		let title = attachment
			.title
			.as_deref()
			.and_then(sanitize_title)
			.or_else(|| sanitize_title(&attachment.filename));
		Self {
			channel,
			message,
			id: attachment.id,
			filename: attachment.filename.clone(),
			title,
			content_type: attachment.content_type.clone(),
			size: attachment.size,
			url: attachment.url.clone(),
			duration_secs: attachment.duration_secs,
		}
	}

	/// 曲の識別子 (`discord:<チャンネル>/<メッセージ>/<添付>`) を返す。
	///
	/// # 例
	/// `let key = attachment.key();`
	pub fn key(&self) -> TrackKey {
		TrackKey::attachment(self.channel, self.message, self.id)
	}

	/// 音声の添付か。
	///
	/// - 型が音声なら true、音声以外の型なら拡張子を問わず false
	/// - 型が無いか汎用なら、ファイル名の拡張子 (大小を問わない) で決める
	///
	/// # 戻り値
	/// 再生を試みてよい添付なら true
	///
	/// # 例
	/// `let playable: Vec<_> = refs.into_iter().filter(AttachmentRef::is_audio).collect();`
	pub fn is_audio(&self) -> bool {
		match classify_type(self.content_type.as_deref()) {
			TypeClass::Audio => true,
			TypeClass::Other => false,
			TypeClass::Sniff => self.filename.rsplit_once('.').is_some_and(|(_, ext)| {
				AUDIO_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str())
			}),
		}
	}

	/// 表示に使う題名を返す。
	///
	/// # 戻り値
	/// 整えた題名。無ければファイル名
	///
	/// # 例
	/// `let name = attachment.display_title();`
	pub fn display_title(&self) -> &str {
		self.title.as_deref().unwrap_or(&self.filename)
	}

	/// 再生に使う解決結果にする。
	///
	/// - 期限は URL の `ex`。長さは秒に丸める (負や有限でない値は None)
	///
	/// # 戻り値
	/// `format_id` が `discord`、`protocol` が `https` の解決結果
	///
	/// # 例
	/// `let stream = attachment.to_stream();`
	pub fn to_stream(&self) -> ResolvedStream {
		let duration_s = self
			.duration_secs
			.filter(|secs| secs.is_finite() && *secs >= 0.0)
			// 範囲外は飽和する (u32 の上限を超える長さは無い)
			.map(|secs| secs.round() as u32);
		ResolvedStream {
			key: self.key(),
			title: self.display_title().to_owned(),
			duration_s,
			url: self.url.clone(),
			http_headers: BTreeMap::new(),
			filesize: self.size,
			format_id: ATTACHMENT_FORMAT_ID.to_owned(),
			expires_at: discord_expiry(&self.url),
			available_at: None,
			is_live: false,
			protocol: ATTACHMENT_PROTOCOL.to_owned(),
			thumbnail: None,
			webpage_url: None,
			hls: None,
			hls_cookie: None,
		}
	}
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
///
/// - `truncated` はワーカーが持ち時間のうちに読み切れず、先頭からの途中までになった一覧か。
///   キャッシュから返す一覧は求めた件数を満たすときだけ使うため、常に偽
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistMeta {
	pub title: Option<String>,
	pub entries: Vec<TrackMeta>,
	#[serde(default)]
	pub truncated: bool,
}

/// 再生に使う音声ストリームの解決結果。
///
/// - `expires_at` は UNIX 秒。期限前に再解決する判断に使う。None は期限が不明で、
///   キャッシュせず、期限の確認を省いて 403 を受けたときの `refresh` に任せる
/// - `available_at` は UNIX 秒。YouTube は再生前の広告の秒数が過ぎるまで URL を 403 で拒むため、
///   この時刻までは取得を始めない。None は待たない
/// - `http_headers` はチャンク取得時にそのまま付ける
/// - `thumbnail` はワーカーが返した画像の URL。無ければ None (以前に保存した値を `track_meta` が残す)
/// - `hls` は SoundCloud の HLS の曲の断片の目録。直列化せず、比較 (`==`) にも含めない
/// - `hls_cookie` はニコニコ動画の配信への要求に付ける Cookie。ワーカーの応答から読み、`Debug` には値を出さない
#[derive(Debug, Clone, Serialize, Deserialize)]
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
	#[serde(default)]
	pub thumbnail: Option<String>,
	/// ワーカーが返す曲のページの URL。無ければ None
	#[serde(default)]
	pub webpage_url: Option<String>,
	/// 断片の目録。SoundCloud の HLS の曲で目録を作れたときだけ Some。DB にもワーカーとのやり取りにも載せない
	#[serde(skip)]
	pub hls: Option<Arc<HlsIndex>>,
	/// ニコニコ動画の配信への要求に付ける Cookie (`domand_bid=<値>`)。ニコニコ動画以外は None
	#[serde(default)]
	pub hls_cookie: Option<HlsCookie>,
}

/// HLS の配信への要求に付ける Cookie の値 (`name=value` の形)。
///
/// - 認証に使う値のため、`Debug` では中身を出さない (ログとエラーの文言に載せない)
/// - 直列化では文字列のまま扱う
///
/// # 呼び出し例
/// ```ignore
/// let cookie = HlsCookie::from("domand_bid=abc");
/// request.header("Cookie", cookie.as_str());
/// ```
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HlsCookie(String);

impl HlsCookie {
	/// Cookie の文字列 (`name=value`) を返す。
	///
	/// # 戻り値
	/// 要求の `Cookie` ヘッダの値にそのまま使える文字列
	///
	/// # 呼び出し例
	/// `let header = cookie.as_str();`
	pub fn as_str(&self) -> &str {
		&self.0
	}
}

impl From<String> for HlsCookie {
	/// 文字列から作る。
	///
	/// # 例
	/// `let cookie = HlsCookie::from("domand_bid=abc".to_owned());`
	fn from(value: String) -> Self {
		Self(value)
	}
}

impl From<&str> for HlsCookie {
	/// 文字列から作る。
	///
	/// # 例
	/// `let cookie = HlsCookie::from("domand_bid=abc");`
	fn from(value: &str) -> Self {
		Self(value.to_owned())
	}
}

impl std::fmt::Debug for HlsCookie {
	/// 値を伏せて出す。
	///
	/// # 例
	/// `assert_eq!(format!("{:?}", HlsCookie::from("a=b")), "HlsCookie(***)");`
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("HlsCookie(***)")
	}
}

/// ChunkedRequest で再生できるストリームの `protocol` の値 (yt-dlp の表記)。他は PipeInput で再生する。
pub const CHUNKED_PROTOCOL: &str = "https";

impl ResolvedStream {
	/// PipeInput で再生するか (ライブ配信と、断片の目録を持たない https 以外の配信)。
	///
	/// - 断片の目録 (`hls`) を持つ SoundCloud とニコニコ動画の曲は、HLS の印 (`protocol`) が https でなくても
	///   PipeInput にしない (入力の層が目録から `HlsRequest` を作る)。目録を作れなかった曲は PipeInput にする
	/// - YouTube と Bandcamp は目録を持たないため、`protocol` とライブ配信かだけで決まる
	///
	/// # 戻り値
	/// PipeInput で再生するなら true
	///
	/// # 呼び出し例
	/// ```ignore
	/// if stream.uses_pipe() { /* 準備しない */ }
	/// ```
	pub fn uses_pipe(&self) -> bool {
		self.is_live || (self.protocol != CHUNKED_PROTOCOL && self.hls.is_none())
	}
}

impl PartialEq for ResolvedStream {
	/// `hls` を除いた欄で比べる。
	///
	/// - 目録は解決のたびに作り直す付属物で、同じ曲の同じ形式かの判断には使わない
	/// - 欄を足したら比べ忘れないよう、分解して全欄を名前で挙げる
	///
	/// # 例
	/// `assert_eq!(cached_stream, fresh_stream);`
	fn eq(&self, other: &Self) -> bool {
		let Self {
			key,
			title,
			duration_s,
			url,
			http_headers,
			filesize,
			format_id,
			expires_at,
			available_at,
			is_live,
			protocol,
			thumbnail,
			webpage_url,
			hls: _,
			hls_cookie,
		} = self;
		*key == other.key
			&& *title == other.title
			&& *duration_s == other.duration_s
			&& *url == other.url
			&& *http_headers == other.http_headers
			&& *filesize == other.filesize
			&& *format_id == other.format_id
			&& *expires_at == other.expires_at
			&& *available_at == other.available_at
			&& *is_live == other.is_live
			&& *protocol == other.protocol
			&& *thumbnail == other.thumbnail
			&& *webpage_url == other.webpage_url
			&& *hls_cookie == other.hls_cookie
	}
}

impl Eq for ResolvedStream {}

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
	/// 直リンクの配信元に届かない、または取得を拒まれた (Bot 内で決める)
	DirectUnreachable,
	/// SoundCloud の試聴しか取れない曲 (ワーカーが返す)
	Preview,
	/// 暗号化 (DRM) された曲。YouTube の DRM の動画でも返る (ワーカーが返す)
	Drm,
	/// 設定で SoundCloud の再生を受け付けない (Bot 内で決める)
	SoundCloudDisabled,
	/// 曲が長すぎて断片の一覧が上限を超える (Bot 内で決める)
	TooLong,
	/// 有料・会員限定の動画。YouTube のメンバー限定の動画でも返る (ワーカーが返す)
	Paid,
	/// 公開前の動画 (配信予定、プレミア。ワーカーが返す)
	Upcoming,
	/// 設定でニコニコ動画の再生を受け付けない (Bot 内で決める)
	NiconicoDisabled,
	/// SoundCloud の短縮リンクの展開で要求の出し過ぎ (429) を受けた (Bot 内で決める)
	SoundCloudRateLimited,
}

/// 解決処理全体のエラー。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResolveError {
	/// エラーコード付きの解決の失敗。ワーカーの応答のほか、Bot 内で解決する添付と直リンクの失敗も入る
	/// (コードの `Blocked` などで見分ける)。
	#[error("解決のエラー: {code:?}: {message}")]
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
	/// 利用者が待つ解決の待ち行列が満杯で、要求を受け付けなかった。
	#[error("解決の待ち行列が満杯です")]
	Busy,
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

#[cfg(test)]
mod tests {
	use super::*;

	/// 改行・タブ・行区切りは空白に直し、制御文字と不可視の文字は除く。
	#[test]
	fn sanitize_title_turns_line_breaks_into_spaces() {
		assert_eq!(
			sanitize_title("Live\nVersion"),
			Some("Live Version".to_owned())
		);
		assert_eq!(sanitize_title("a\tb\u{2028}c"), Some("a b c".to_owned()));
		assert_eq!(sanitize_title(" a\u{202E}b   c "), Some("ab c".to_owned()));
		assert_eq!(sanitize_title("\u{0007}x"), Some("x".to_owned()));
	}
}

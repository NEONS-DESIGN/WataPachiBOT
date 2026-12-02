//! 通知と曲の一覧を Embed にする。
//! - 本文は messages の key を args で描画したもの。色は key の分類で決める
//! - Discord の上限 (説明 4096 文字、フィールド 1024 文字) を超える文字列は末尾を `...` にして切る

use twilight_model::channel::message::Embed;
use twilight_util::builder::embed::{
	EmbedBuilder, EmbedFieldBuilder, EmbedFooterBuilder, ImageSource,
};
use url::Url;

use crate::config::{UiConfig, MESSAGE_URL_CHANNEL, MESSAGE_URL_GUILD, MESSAGE_URL_MESSAGE};
use crate::domain::{
	ChannelId, GuildId, MessageId, TrackKey, TrackKind, SOUNDCLOUD_API_HOST, SOUNDCLOUD_HOST,
};
use crate::guild::notifier::{Card, Notice, PlaylistCard, TrackCard};
use crate::messages::{Messages, NoticeColor, RenderedNotice};

/// エラーの色。
pub const COLOR_RED: u32 = 0xFF4686;
/// 注意の色。
pub const COLOR_YELLOW: u32 = 0xF1C40F;
/// 操作の結果の色。
pub const COLOR_GREEN: u32 = 0x00976B;
/// 再生と一覧の色。
pub const COLOR_BLUE: u32 = 0x1F64E1;

/// Embed の説明の上限文字数。
pub const DESCRIPTION_LIMIT: usize = 4096;
/// Embed のフィールド値の上限文字数。
pub const FIELD_VALUE_LIMIT: usize = 1024;
/// Embed のフィールド名の上限文字数。
pub const FIELD_NAME_LIMIT: usize = 256;
/// Embed のフッターの上限文字数。
pub const FOOTER_LIMIT: usize = 2048;
/// 1 つの Embed に付けられるフィールドの上限数。
pub const MAX_FIELDS: usize = 25;
/// 再生中のカードのタイトルの上限文字数。
const CARD_TITLE_LIMIT: usize = 100;
/// カードを拒まれたときの簡易表示の、曲名の上限文字数 (旧 Bot と同じ)。
const FALLBACK_TITLE_LIMIT: usize = 50;
/// 一覧 1 行のタイトルの上限文字数。
const LIST_TITLE_LIMIT: usize = 45;
/// 一覧の 1 ページの件数。
pub const PER_PAGE: u32 = 10;
/// Embed の題名の上限文字数。
pub const TITLE_LIMIT: usize = 256;
/// 長さが分からない (0 を含む) ときの表示。長さ不明を、時刻のように見える `00:00` で出さない
const UNKNOWN_DURATION: &str = "--:--";
/// 切り詰めた文字列の末尾。
const ELLIPSIS: &str = "...";
/// カードのリンクに使う SoundCloud の曲のページの URL の方式。
const SOUNDCLOUD_PAGE_SCHEME: &str = "https";
/// 部品の並び (`Notice::lists`) をつなぐ区切りの部品の文字列のキー。
const LIST_SEPARATOR_KEY: &str = "ui.list_separator";

/// 一覧の 1 行。`?qlist` と `?history` で共用する。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackLine {
	/// 一覧に出す番号 (1 始まり)
	pub number: u32,
	pub key: TrackKey,
	pub title: String,
	pub duration_s: Option<u32>,
}

/// 文字数 (バイト数ではない) が `limit` を超えるなら、末尾を `...` にして `limit` 文字に収める。
///
/// # 引数
/// - `text`: 切る文字列
/// - `limit`: 上限の文字数
///
/// # 戻り値
/// `limit` 文字以内の文字列。収まっていればそのまま
///
/// # 例
/// ```
/// # use watapachi_bot::ui::embed::truncate;
/// assert_eq!(truncate("abcdef", 5), "ab...");
/// assert_eq!(truncate("abc", 5), "abc");
/// ```
pub fn truncate(text: &str, limit: usize) -> String {
	if text.chars().count() <= limit {
		return text.to_owned();
	}
	let keep = limit.saturating_sub(ELLIPSIS.chars().count());
	let mut out: String = text.chars().take(keep).collect();
	out.push_str(ELLIPSIS);
	out
}

/// 秒数を `MM:SS` (1 時間以上は `HH:MM:SS`) にする。None と 0 は長さ不明の `--:--`。
///
/// # 引数
/// - `secs`: 長さの秒数 (分からなければ None)
///
/// # 戻り値
/// 表示用の文字列
///
/// # 例
/// ```
/// # use watapachi_bot::ui::embed::format_duration;
/// assert_eq!(format_duration(Some(65)), "01:05");
/// assert_eq!(format_duration(None), "--:--");
/// ```
pub fn format_duration(secs: Option<u32>) -> String {
	match secs.filter(|s| *s > 0) {
		Some(secs) => format_position(secs),
		None => UNKNOWN_DURATION.to_owned(),
	}
}

/// 曲の中の位置の秒数を `MM:SS` (1 時間以上は `HH:MM:SS`) にする。0 は曲の頭の `00:00`。
///
/// - 長さの表示 (`format_duration`) と違い、0 を不明として扱わない
///
/// # 引数
/// - `secs`: 曲の頭からの秒数
///
/// # 戻り値
/// 表示用の文字列
///
/// # 例
/// ```
/// # use watapachi_bot::ui::embed::format_position;
/// assert_eq!(format_position(601), "10:01");
/// assert_eq!(format_position(0), "00:00");
/// assert_eq!(format_position(3661), "01:01:01");
/// ```
pub fn format_position(secs: u32) -> String {
	let (hours, minutes, seconds) = (secs / 3600, secs / 60 % 60, secs % 60);
	if hours > 0 {
		format!("{hours:02}:{minutes:02}:{seconds:02}")
	} else {
		format!("{minutes:02}:{seconds:02}")
	}
}

/// 色の分類を Embed の色の値にする。
///
/// # 引数
/// - `color`: 色の分類
///
/// # 戻り値
/// `COLOR_*` の値
///
/// # 例
/// ```
/// # use watapachi_bot::messages::NoticeColor;
/// # use watapachi_bot::ui::embed::{color_value, COLOR_RED};
/// assert_eq!(color_value(NoticeColor::Red), COLOR_RED);
/// ```
pub fn color_value(color: NoticeColor) -> u32 {
	match color {
		NoticeColor::Red => COLOR_RED,
		NoticeColor::Yellow => COLOR_YELLOW,
		NoticeColor::Green => COLOR_GREEN,
		NoticeColor::Blue => COLOR_BLUE,
	}
}

/// 行頭にあると見出し・引用・箇条書きとして効く文字。
const LINE_START_SPECIALS: &[char] = &['#', '>', '-'];
/// Markdown の書式として効く文字 (バックスラッシュは別に扱う)。
const MARKDOWN_SPECIALS: &[char] = &['[', ']', '*', '_', '`', '~', '|'];
/// コードの囲み (バッククォート) の中へ入れる文字列で、バッククォートの代わりに使う文字。
/// - コードの中ではバックスラッシュの逃がしが効かず、バッククォートがあると囲みが途中で閉じるため
const CODE_SPAN_BACKTICK_SUBSTITUTE: char = '\'';

/// タイトルを Discord の Markdown として効かない文字列にする。
///
/// - 改行 (CR、LF) は空白にする (リンクの記法が途切れるため)
/// - バックスラッシュを先に逃がし、続けて `[` `]` `*` `_` `` ` `` `~` `|` を逃がす
/// - 地の文へ差し込む値に使う。コードの囲みの中へ入れる値には `code_span_text` を使う
///
/// # 引数
/// - `title`: 逃がす文字列
///
/// # 戻り値
/// 逃がした文字列
///
/// # 例
/// ```ignore
/// assert_eq!(escape_markdown("a_b"), "a\\_b");
/// ```
pub fn escape_markdown(title: &str) -> String {
	let mut out = String::with_capacity(title.len());
	for c in title.chars() {
		match c {
			'\r' | '\n' => out.push(' '),
			'\\' => out.push_str("\\\\"),
			c if MARKDOWN_SPECIALS.contains(&c) => {
				out.push('\\');
				out.push(c);
			}
			c => out.push(c),
		}
	}
	out
}

/// コードの囲み (`` `{title}` ``) の中へ入れても囲みが壊れない文字列にする。
///
/// - バッククォートは `CODE_SPAN_BACKTICK_SUBSTITUTE` に、改行 (CR、LF) は空白に置き換える
/// - 他の文字はそのまま (コードの中では Markdown が効かないため)
///
/// # 引数
/// - `text`: 囲みの中へ入れる文字列
///
/// # 戻り値
/// 置き換えた文字列
///
/// # 例
/// ```ignore
/// assert_eq!(code_span_text("a`b"), "a'b");
/// ```
pub fn code_span_text(text: &str) -> String {
	text.chars()
		.map(|c| match c {
			'`' => CODE_SPAN_BACKTICK_SUBSTITUTE,
			'\r' | '\n' => ' ',
			c => c,
		})
		.collect()
}

/// 行頭で見出し・引用・箇条書きとして効く文字 (`#`・`>`・`-`) で始まるなら、その 1 文字を逃がす。
///
/// - `escape_markdown` の後に使う (改行は空白になっているため、行頭は文字列の先頭だけ)
/// - 先頭の空白は除いてから判定する (`"  # a"` のように空白を前に置いても見出しとして効かないようにする)
///
/// # 引数
/// - `text`: 逃がし済みの文字列
///
/// # 戻り値
/// 先頭の空白を除き、必要なら先頭の 1 文字を逃がした文字列
///
/// # 例
/// ```ignore
/// assert_eq!(escape_line_start("  # a"), "\\# a");
/// ```
fn escape_line_start(text: &str) -> String {
	let trimmed = text.trim_start();
	if trimmed.starts_with(LINE_START_SPECIALS) {
		format!("\\{trimmed}")
	} else {
		trimmed.to_owned()
	}
}

/// 逃がし済みの文字列を `limit` 文字に収める。
///
/// - 切り口が逃がしの途中 (末尾が奇数個のバックスラッシュ) になったら、その 1 文字を落とす
/// - 切ったときは末尾を `...` にする
///
/// # 引数
/// - `escaped`: 逃がし済みの文字列
/// - `limit`: 上限の文字数
///
/// # 戻り値
/// `limit` 文字以内の文字列。収まっていればそのまま
///
/// # 例
/// ```ignore
/// assert_eq!(truncate_escaped("abc\\_def", 7), "abc...");
/// ```
fn truncate_escaped(escaped: &str, limit: usize) -> String {
	if escaped.chars().count() <= limit {
		return escaped.to_owned();
	}
	let keep = limit.saturating_sub(ELLIPSIS.chars().count());
	let mut out: String = escaped.chars().take(keep).collect();
	let trailing = out.chars().rev().take_while(|c| *c == '\\').count();
	if trailing % 2 == 1 {
		out.pop();
	}
	out.push_str(ELLIPSIS);
	out
}

/// `[タイトル](URL)` の記法を作る。
///
/// - タイトルは Markdown として効かないように逃がす (改行は空白、バックスラッシュと `[` `]` `*` `_` `` ` `` `~` `|`)
/// - URL の丸括弧は記法を壊すので `%28` `%29` にする
/// - 記法が `limit` 文字を超えるなら、逃がしたタイトルだけ (`limit` 文字に切る) にする
///
/// # 引数
/// - `title`: リンクの文字列にするタイトル (逃がす前)
/// - `url`: リンク先
/// - `limit`: 上限の文字数
///
/// # 戻り値
/// リンクの記法、または収まらなければ逃がして切ったタイトル
///
/// # 例
/// ```
/// # use watapachi_bot::ui::embed::title_link;
/// assert_eq!(title_link("a", "https://x/", 100), "[a](https://x/)");
/// ```
pub fn title_link(title: &str, url: &str, limit: usize) -> String {
	let text = escape_markdown(title);
	let url = url.replace('(', "%28").replace(')', "%29");
	let link = format!("[{text}]({url})");
	if link.chars().count() <= limit {
		link
	} else {
		truncate_escaped(&text, limit)
	}
}

/// 動画の URL。`ui.watch_url` の `{id}` を動画 ID に置き換える。
///
/// # 引数
/// - `ui`: URL の雛形
/// - `id`: 動画 ID
///
/// # 戻り値
/// 動画の URL
///
/// # 例
/// ```ignore
/// let url = watch_url(&config.ui, &track.key);
/// ```
fn watch_url(ui: &UiConfig, id: &TrackKey) -> String {
	ui.watch_url.replace("{id}", &id.0)
}

/// Discord のメッセージへのリンク。`ui.message_url` の `{guild}`・`{channel}`・`{message}` を ID に置き換える。
///
/// - 添付の曲の元のメッセージを指すのに使う
///
/// # 引数
/// - `ui`: URL の雛形
/// - `guild`: メッセージのサーバー
/// - `channel`: メッセージのチャンネル
/// - `message`: メッセージ
///
/// # 戻り値
/// メッセージへのリンク
///
/// # 例
/// ```ignore
/// let url = message_url(&config.ui, guild, attachment.channel, attachment.message);
/// ```
pub fn message_url(
	ui: &UiConfig,
	guild: GuildId,
	channel: ChannelId,
	message: MessageId,
) -> String {
	ui.message_url
		.replace(MESSAGE_URL_GUILD, &guild.to_string())
		.replace(MESSAGE_URL_CHANNEL, &channel.to_string())
		.replace(MESSAGE_URL_MESSAGE, &message.to_string())
}

/// 動画のサムネイルの URL。`ui.thumbnail_url` の `{id}` を動画 ID に置き換える。
///
/// # 引数
/// - `ui`: URL の雛形
/// - `id`: 動画 ID
///
/// # 戻り値
/// サムネイルの URL
///
/// # 例
/// ```ignore
/// let image = thumbnail_url(&config.ui, &track.key);
/// ```
fn thumbnail_url(ui: &UiConfig, id: &TrackKey) -> String {
	ui.thumbnail_url.replace("{id}", &id.0)
}

/// 曲のリンク先。音源ごとに決める。
///
/// - YouTube は `ui.watch_url`、SoundCloud と Bandcamp とニコニコ動画と直リンクは識別子の URL そのもの
/// - 添付は元のメッセージへのリンク (`ui.message_url`)。識別子が読めなければ (起きない) 識別子をそのまま返す
///
/// # 引数
/// - `ui`: URL の雛形
/// - `guild`: 曲のカードや一覧のサーバー (添付のメッセージへのリンクに使う)
/// - `key`: 曲の識別子
///
/// # 戻り値
/// 曲のリンク先
///
/// # 例
/// ```ignore
/// let url = track_url(&config.ui, guild, &track.key);
/// ```
pub fn track_url(ui: &UiConfig, guild: GuildId, key: &TrackKey) -> String {
	match key.kind() {
		TrackKind::YouTube => watch_url(ui, key),
		TrackKind::SoundCloud | TrackKind::Bandcamp | TrackKind::Niconico | TrackKind::Direct => {
			key.0.clone()
		}
		TrackKind::Attachment => key.attachment_parts().map_or_else(
			|| key.0.clone(),
			|parts| message_url(ui, guild, parts.channel, parts.message),
		),
	}
}

/// 曲のカードのリンク先。
///
/// - SoundCloud の番号の形 (`api-v2.soundcloud.com/tracks/<番号>`) の曲は、解決で分かった曲のページの URL
///   (`webpage_url`) を使う。番号の形の URL はブラウザで開いても曲のページにならないため
/// - 曲のページの URL は、https の `soundcloud.com` のものだけを使う。そうでなければ (無いときも) `track_url` と同じ
/// - 返すのは読み直した URL の文字列 (`Url::as_str`)。前後の空白や途中の改行・タブは読み直しで消えるか
///   符号化されるため、Markdown のリンクを崩さない
/// - キューの一覧の行は `track_url` のまま (行は解決の結果を持たないため)
///
/// # 引数
/// - `ui`: URL の雛形
/// - `track`: 曲のカードの中身
///
/// # 戻り値
/// カードのリンク先
///
/// # 例
/// ```ignore
/// let url = card_track_url(&config.ui, &track);
/// ```
pub fn card_track_url(ui: &UiConfig, track: &TrackCard) -> String {
	let page = track
		.webpage_url
		.as_deref()
		.filter(|_| is_soundcloud_api_key(&track.key))
		.and_then(soundcloud_page);
	match page {
		Some(page) => page.as_str().to_owned(),
		None => track_url(ui, track.guild, &track.key),
	}
}

/// SoundCloud の番号の形の識別子か。
///
/// # 引数
/// - `key`: 曲の識別子
///
/// # 戻り値
/// SoundCloud の曲で、ホストが `api-v2.soundcloud.com` なら true
///
/// # 例
/// `if is_soundcloud_api_key(&track.key) { /* 曲のページを使う */ }`
fn is_soundcloud_api_key(key: &TrackKey) -> bool {
	key.kind() == TrackKind::SoundCloud
		&& Url::parse(&key.0).is_ok_and(|url| url.host_str() == Some(SOUNDCLOUD_API_HOST))
}

/// 解決で分かった曲のページの URL を読み、SoundCloud の曲のページとして使えるものだけを返す
/// (https で、ホストが `soundcloud.com`)。
///
/// # 引数
/// - `url`: 解決で分かった曲のページの URL
///
/// # 戻り値
/// 読み直した URL。読めない、または使えなければ None
///
/// # 例
/// `let page = soundcloud_page("https://soundcloud.com/a/b");`
fn soundcloud_page(url: &str) -> Option<Url> {
	Url::parse(url).ok().filter(|url| {
		url.scheme() == SOUNDCLOUD_PAGE_SCHEME && url.host_str() == Some(SOUNDCLOUD_HOST)
	})
}

/// カードに出す曲の画像の URL。
///
/// - YouTube は `ui.thumbnail_url` の画像 (渡された値は使わない)
/// - それ以外 (SoundCloud、Bandcamp、ニコニコ動画、添付、直リンク) は渡された値 (解決で分かったもの、`track_meta` に残した値)。
///   無ければ画像なし
///
/// # 引数
/// - `ui`: URL の雛形
/// - `key`: 曲の識別子
/// - `thumbnail`: 解決で分かった画像の URL
///
/// # 戻り値
/// 画像の URL。出せなければ None
///
/// # 例
/// ```ignore
/// let image = thumbnail_for(&config.ui, &track.key, track.thumbnail.as_deref());
/// ```
pub fn thumbnail_for(ui: &UiConfig, key: &TrackKey, thumbnail: Option<&str>) -> Option<String> {
	match key.kind() {
		TrackKind::YouTube => Some(thumbnail_url(ui, key)),
		_ => thumbnail.map(str::to_owned),
	}
}

/// カードのフッターに出す、リクエストした人の表示名とアイコン。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requester {
	pub name: String,
	pub icon_url: String,
}

/// 通知 1 件を Embed にする。
///
/// - 題名・本文・色は `notice.key` の通知を `notice.args` と `{prefix}` で描画したもの
/// - `notice.lists` の部品は通知の言語で描き、`ui.list_separator` でつないで差し込む
///   (題名は 256 文字、本文は 4096 文字で切る)
/// - 管理者向けの文があれば、`ui.admin_field` の項目 (横に並べない) にする
/// - `card` があれば、`card_embed` でカードにする (本文の差し込みは同じ `args` と `{prefix}`)
///
/// # 引数
/// - `messages`: メッセージ表
/// - `ui`: URL の雛形
/// - `prefix`: コマンドの接頭辞 (本文の `{prefix}` を置き換える)
/// - `notice`: 通知
/// - `requester`: カードを頼んだ人の表示。分からなければ None (カードにメンションの項目を足す)
///
/// # 戻り値
/// 通知の Embed
///
/// # 例
/// ```ignore
/// let embed = notice_embed(&messages, &config.ui, "?", &notice, None);
/// ```
pub fn notice_embed(
	messages: &Messages,
	ui: &UiConfig,
	prefix: &str,
	notice: &Notice,
	requester: Option<&Requester>,
) -> Embed {
	let separator = messages.render(LIST_SEPARATOR_KEY, &[]);
	let lists: Vec<(&str, String)> = notice
		.lists
		.iter()
		.map(|(name, parts)| {
			let rendered: Vec<String> = parts.iter().map(|key| messages.render(key, &[])).collect();
			(*name, rendered.join(&separator))
		})
		.collect();
	let mut args: Vec<(&str, &str)> = notice
		.args
		.iter()
		.chain(lists.iter())
		.map(|(name, value)| (*name, value.as_str()))
		.collect();
	if !args.iter().any(|(name, _)| *name == "prefix") {
		args.push(("prefix", prefix));
	}
	if let Some(card) = &notice.card {
		return card_embed(messages, ui, notice.key, &args, card, requester);
	}
	let rendered = messages.notice(notice.key, &args);
	let mut builder = titled_builder(&rendered);
	if let Some(text) = &rendered.text {
		builder = builder.description(truncate(text, DESCRIPTION_LIMIT));
	}
	if let Some(admin) = &rendered.admin {
		builder = builder.field(EmbedFieldBuilder::new(
			messages.render("ui.admin_field", &[]),
			truncate(admin, FIELD_VALUE_LIMIT),
		));
	}
	builder.build()
}

/// 題名 (256 文字で切る) と色だけを持つ Embed の組み立てを始める。
///
/// # 引数
/// - `rendered`: 描画済みの通知 (題名が無ければ題名を付けない)
///
/// # 戻り値
/// 題名と色を設定した組み立て途中の Embed
///
/// # 例
/// ```ignore
/// let builder = titled_builder(&messages.notice(key, &[]));
/// ```
fn titled_builder(rendered: &RenderedNotice) -> EmbedBuilder {
	let builder = EmbedBuilder::new().color(color_value(rendered.color));
	match &rendered.title {
		Some(title) => builder.title(truncate(title, TITLE_LIMIT)),
		None => builder,
	}
}

/// 曲のカードの Embed。題名・本文・色は `key` の通知を `args` で描画したものから取る。
///
/// - 曲 (再生中・キューに追加)：タイトル (100 文字で切ったリンク)、再生時間と待機数 (横並び。待機数は 1 以上のときだけ)、サムネイル
/// - 復元：曲と同じ項目に、再生時間と待機数の間へ再開箇所 (横並び) を足す
/// - プレイリスト：プレイリスト名のリンク、追加曲数 (と断った曲数。横並び)、1 曲目のサムネイル
/// - 通知に本文があれば説明にする (4096 文字で切る)
/// - `requester` があれば「Requested by: 名前」とアイコンのフッター、無ければメンションの項目 (横並び) を足す
///
/// # 引数
/// - `messages`: メッセージ表
/// - `ui`: URL の雛形
/// - `key`: 通知のキー (`play.now_playing` など)
/// - `args`: 本文への差し込み (`{prefix}` など)
/// - `card`: カードの中身
/// - `requester`: 頼んだ人の表示
///
/// # 戻り値
/// カードの Embed
///
/// # 例
/// ```ignore
/// let embed = card_embed(&messages, &config.ui, "play.queued", &[], &card, Some(&requester));
/// ```
fn card_embed(
	messages: &Messages,
	ui: &UiConfig,
	key: &str,
	args: &[(&str, &str)],
	card: &Card,
	requester: Option<&Requester>,
) -> Embed {
	let rendered = messages.notice(key, args);
	let mut builder = titled_builder(&rendered);
	if let Some(text) = &rendered.text {
		builder = builder.description(truncate(text, DESCRIPTION_LIMIT));
	}
	let image = match card {
		Card::NowPlaying(track) | Card::Queued(track) => {
			builder = track_fields(builder, messages, ui, track, None);
			thumbnail_for(ui, &track.key, track.thumbnail.as_deref())
		}
		Card::Restored(restored) => {
			let track = &restored.track;
			builder = track_fields(builder, messages, ui, track, Some(restored.position_s));
			thumbnail_for(ui, &track.key, track.thumbnail.as_deref())
		}
		Card::Playlist(list) => {
			builder = playlist_fields(builder, messages, list);
			list.first_key
				.as_ref()
				.and_then(|key| thumbnail_for(ui, key, None))
		}
	};
	builder = with_requester(builder, messages, card, requester);
	// 雛形が不正な URL になっても、画像を付けないだけで通知は出す
	if let Some(image) = image.and_then(|url| ImageSource::url(url).ok()) {
		builder = builder.image(image);
	}
	builder.build()
}

/// Discord がカードを拒んだときに送り直す簡易表示 (旧 Bot と同じ)。
///
/// - 題名はカードの通知の題名、本文は `ui.card_failed` に曲名かプレイリスト名を 50 文字で切って差し込んだもの、色は赤
/// - 名前は切った後に Markdown として効かないように逃がす (行頭の `#`・`>`・`-` も逃がす)
/// - 項目、画像、フッターは付けない (拒まれた原因になりうるため)
///
/// # 引数
/// - `messages`: メッセージ表
/// - `key`: カードの通知のキー
/// - `card`: カードの中身
///
/// # 戻り値
/// 簡易表示の Embed
///
/// # 例
/// ```ignore
/// let embed = card_fallback_embed(&messages, "play.now_playing", &card);
/// ```
pub fn card_fallback_embed(messages: &Messages, key: &str, card: &Card) -> Embed {
	let rendered = messages.notice(key, &[]);
	let name = match card {
		Card::NowPlaying(track) | Card::Queued(track) => track.title.clone(),
		Card::Restored(restored) => restored.track.title.clone(),
		Card::Playlist(list) => list
			.title
			.clone()
			.unwrap_or_else(|| messages.render("ui.unknown_title", &[])),
	};
	let shown = escape_line_start(&escape_markdown(&truncate(&name, FALLBACK_TITLE_LIMIT)));
	let text = messages.render("ui.card_failed", &[("title", &shown)]);
	let mut builder = EmbedBuilder::new()
		.color(COLOR_RED)
		.description(truncate(&text, DESCRIPTION_LIMIT));
	if let Some(title) = &rendered.title {
		builder = builder.title(truncate(title, TITLE_LIMIT));
	}
	builder.build()
}

/// 曲のカードの項目 (タイトル、再生時間、再開箇所、待機数) を足す。
///
/// - タイトルは 100 文字で切ってリンクにする。再生時間・再開箇所・待機数は横に並べる
/// - 再開箇所は `resume_at` があるとき (復元のカード) だけ足す
/// - 待機数が 0 (キューに次の曲が無い) のときは、待機数の項目を足さない
///
/// # 引数
/// - `builder`: 組み立て途中の Embed
/// - `messages`: メッセージ表
/// - `ui`: URL の雛形
/// - `track`: 曲のカードの中身
/// - `resume_at`: 再開した位置の秒数。復元のカードでなければ None
///
/// # 戻り値
/// 項目を足した組み立て途中の Embed
///
/// # 例
/// ```ignore
/// builder = track_fields(builder, messages, ui, track, None);
/// ```
fn track_fields(
	builder: EmbedBuilder,
	messages: &Messages,
	ui: &UiConfig,
	track: &TrackCard,
	resume_at: Option<u32>,
) -> EmbedBuilder {
	let link = title_link(
		&truncate(&track.title, CARD_TITLE_LIMIT),
		&card_track_url(ui, track),
		FIELD_VALUE_LIMIT,
	);
	let mut builder = builder
		.field(EmbedFieldBuilder::new(
			messages.render("ui.field_title", &[]),
			link,
		))
		.field(
			EmbedFieldBuilder::new(
				messages.render("ui.field_duration", &[]),
				format_duration(track.duration_s),
			)
			.inline(),
		);
	if let Some(secs) = resume_at {
		builder = builder.field(
			EmbedFieldBuilder::new(
				messages.render("ui.field_resume_at", &[]),
				format_position(secs),
			)
			.inline(),
		);
	}
	if track.waiting == 0 {
		return builder;
	}
	let waiting = messages.render("ui.field_waiting", &[("count", &track.waiting.to_string())]);
	builder.field(
		EmbedFieldBuilder::new(messages.render("ui.field_waiting_name", &[]), waiting).inline(),
	)
}

/// プレイリストのカードの項目 (プレイリスト名、追加曲数、断った曲数、途中までの読み込み) を足す。
///
/// - 名前が無ければ `ui.unknown_title` を出す
/// - 断った曲数は 1 以上のときだけ足す
/// - 途中までの読み込みは、一覧を読み切れなかったときだけ足す (幅いっぱいの項目)
///
/// # 引数
/// - `builder`: 組み立て途中の Embed
/// - `messages`: メッセージ表
/// - `list`: プレイリストのカードの中身
///
/// # 戻り値
/// 項目を足した組み立て途中の Embed
///
/// # 例
/// ```ignore
/// builder = playlist_fields(builder, messages, list);
/// ```
fn playlist_fields(
	builder: EmbedBuilder,
	messages: &Messages,
	list: &PlaylistCard,
) -> EmbedBuilder {
	let name = list
		.title
		.clone()
		.unwrap_or_else(|| messages.render("ui.unknown_title", &[]));
	let link = title_link(
		&truncate(&name, CARD_TITLE_LIMIT),
		&list.url,
		FIELD_VALUE_LIMIT,
	);
	let count = |key: &str, n: u32| messages.render(key, &[("count", &n.to_string())]);
	let mut builder = builder
		.field(EmbedFieldBuilder::new(
			messages.render("ui.field_playlist_name", &[]),
			link,
		))
		.field(
			EmbedFieldBuilder::new(
				messages.render("ui.field_added", &[]),
				count("ui.field_added_value", list.added),
			)
			.inline(),
		);
	if list.rejected > 0 {
		builder = builder.field(
			EmbedFieldBuilder::new(
				messages.render("ui.field_rejected", &[]),
				count("ui.field_rejected_value", list.rejected),
			)
			.inline(),
		);
	}
	if let Some(read) = list.partial {
		builder = builder.field(EmbedFieldBuilder::new(
			messages.render("ui.field_partial", &[]),
			count("ui.field_partial_value", read),
		));
	}
	builder
}

/// 頼んだ人のフッター、または (表示が分からなければ) メンションの項目を足す。
///
/// - アイコンの URL が不正なら、アイコンを付けずに名前だけ出す
///
/// # 引数
/// - `builder`: 組み立て途中の Embed
/// - `messages`: メッセージ表
/// - `card`: カードの中身 (メンションに使う利用者を持つ)
/// - `requester`: 頼んだ人の表示 (分からなければ None)
///
/// # 戻り値
/// フッターか項目を足した組み立て途中の Embed
///
/// # 例
/// ```ignore
/// builder = with_requester(builder, messages, card, requester);
/// ```
fn with_requester(
	builder: EmbedBuilder,
	messages: &Messages,
	card: &Card,
	requester: Option<&Requester>,
) -> EmbedBuilder {
	let Some(requester) = requester else {
		let (_, user) = card.requester();
		return builder.field(
			EmbedFieldBuilder::new(
				messages.render("ui.field_requester", &[]),
				format!("<@{}>", user.get()),
			)
			.inline(),
		);
	};
	let text = messages.render("ui.footer_requester", &[("name", &requester.name)]);
	let mut footer = EmbedFooterBuilder::new(truncate(&text, FOOTER_LIMIT));
	if let Ok(icon) = ImageSource::url(&requester.icon_url) {
		footer = footer.icon_url(icon);
	}
	builder.footer(footer)
}

/// 曲の一覧の 1 ページ (`?qlist` と `?history` で共用する)。
///
/// - 1 行は `**{番号}.** [タイトル](URL) `[長さ]``。タイトルは 45 文字で切る
/// - 説明の上限 (4096 文字) に収まらない行はリンクを外し、それでも収まらなければそこで打ち切る
///
/// # 引数
/// - `title`: Embed のタイトル (描画済み)
/// - `lines`: このページの行 (最大 `PER_PAGE` 件を想定)
/// - `ui`: URL の雛形
/// - `guild`: 一覧のサーバー (添付の曲のリンクに使う)
///
/// # 戻り値
/// 一覧のページの Embed
///
/// # 例
/// ```ignore
/// let title = messages.render("ui.queue_title", &[("page", "1"), ("total", "3")]);
/// let embed = track_page(title, &lines, &config.ui, guild);
/// ```
pub fn track_page(title: String, lines: &[TrackLine], ui: &UiConfig, guild: GuildId) -> Embed {
	let mut description = String::new();
	let mut used = 0usize;
	for line in lines {
		let shown = truncate(&line.title, LIST_TITLE_LIMIT);
		let head = format!("**{}.** ", line.number);
		let tail = format!(" `[{}]`", format_duration(line.duration_s));
		let linked = format!(
			"{head}{}{tail}",
			title_link(&shown, &track_url(ui, guild, &line.key), DESCRIPTION_LIMIT)
		);
		let separator = usize::from(!description.is_empty());
		let row = if used + separator + linked.chars().count() <= DESCRIPTION_LIMIT {
			linked
		} else {
			// リンクを外した行も逃がす。残りの予算に収まるよう、逃がした後で切る
			let fixed = head.chars().count() + tail.chars().count();
			let room = DESCRIPTION_LIMIT.saturating_sub(used + separator + fixed);
			format!(
				"{head}{}{tail}",
				truncate_escaped(&escape_markdown(&shown), room)
			)
		};
		let row_len = row.chars().count();
		if used + separator + row_len > DESCRIPTION_LIMIT {
			break;
		}
		if separator == 1 {
			description.push('\n');
		}
		description.push_str(&row);
		used += separator + row_len;
	}
	EmbedBuilder::new()
		.title(truncate(&title, TITLE_LIMIT))
		.description(description)
		.color(COLOR_BLUE)
		.build()
}

//! 添付ファイル (`domain::AttachmentRef`、`gateway::attachments`) の純粋な部分の試験。

use twilight_model::channel::{Attachment, ChannelType};
use twilight_model::guild::Permissions;
use twilight_model::id::Id;

use watapachi_bot::domain::{discord_expiry, AttachmentRef, TrackKey};
use watapachi_bot::gateway::attachments::{can_read_history, history_access_from, HistoryAccess};

const URL: &str = "https://cdn.discordapp.com/attachments/1/2/a.mp3?ex=6750a1b2&is=674f5032&hm=abc";

/// 型とファイル名を指定した添付の参照を作る。
fn att(content_type: Option<&str>, filename: &str) -> AttachmentRef {
	AttachmentRef {
		channel: Id::new(1),
		message: Id::new(2),
		id: Id::new(3),
		filename: filename.to_owned(),
		title: None,
		content_type: content_type.map(str::to_owned),
		size: 100,
		url: URL.to_owned(),
		duration_secs: None,
	}
}

/// twilight の添付を作る。
fn twilight_attachment(filename: &str, title: Option<&str>) -> Attachment {
	Attachment {
		content_type: Some("audio/mpeg".to_owned()),
		ephemeral: false,
		duration_secs: Some(61.6),
		filename: filename.to_owned(),
		flags: None,
		description: None,
		height: None,
		id: Id::new(30),
		placeholder: None,
		placeholder_version: None,
		proxy_url: "https://media.discordapp.net/x".to_owned(),
		size: 4096,
		title: title.map(str::to_owned),
		url: URL.to_owned(),
		waveform: None,
		width: None,
	}
}

#[test]
fn audio_is_decided_by_type_then_extension() {
	assert!(att(Some("audio/mpeg"), "a.bin").is_audio());
	assert!(att(Some("video/mp4"), "a.mp4").is_audio());
	assert!(!att(Some("image/png"), "a.mp3").is_audio()); // 型を優先する
	assert!(att(None, "A.FLAC").is_audio());
	assert!(!att(None, "a.txt").is_audio());
	// 汎用の型は拡張子で決める
	assert!(att(Some("application/octet-stream"), "a.ogg").is_audio());
	assert!(!att(None, "mp3").is_audio());
}

#[test]
fn discord_expiry_reads_hex_ex() {
	assert_eq!(discord_expiry(URL), Some(0x6750a1b2));
	assert_eq!(
		discord_expiry("https://cdn.discordapp.com/attachments/1/2/a.mp3"),
		None
	);
	assert_eq!(
		discord_expiry("https://cdn.discordapp.com/a.mp3?ex=zz"),
		None
	);
	assert_eq!(discord_expiry("not a url"), None);
}

#[test]
fn from_twilight_keeps_ids_and_sanitizes_the_title() {
	let attachment = twilight_attachment("a.mp3", Some("曲\u{202E}名\u{FE0F}"));
	let r = AttachmentRef::from_twilight(Id::new(10), Id::new(20), &attachment);
	assert_eq!(r.key(), TrackKey("discord:10/20/30".to_owned()));
	assert_eq!(r.display_title(), "曲名");
	assert_eq!(r.filename, "a.mp3");
	assert_eq!(r.size, 4096);

	// title が無ければファイル名を整えて使う
	let attachment = twilight_attachment("x\u{200B}y.mp3", None);
	let r = AttachmentRef::from_twilight(Id::new(10), Id::new(20), &attachment);
	assert_eq!(r.display_title(), "xy.mp3");
}

#[test]
fn to_stream_fills_fixed_values() {
	let attachment = twilight_attachment("a.mp3", None);
	let stream = AttachmentRef::from_twilight(Id::new(10), Id::new(20), &attachment).to_stream();
	assert_eq!(stream.key, TrackKey("discord:10/20/30".to_owned()));
	assert_eq!(stream.title, "a.mp3");
	assert_eq!(stream.format_id, "discord");
	assert_eq!(stream.protocol, "https");
	assert_eq!(stream.expires_at, Some(0x6750a1b2));
	assert_eq!(stream.duration_s, Some(62));
	assert_eq!(stream.filesize, 4096);
	assert_eq!(stream.url, URL);
	assert!(stream.http_headers.is_empty());
	assert_eq!(stream.available_at, None);
	assert!(!stream.is_live);
}

#[test]
fn bot_needs_view_history_and_connect_in_voice_text() {
	let view_history = Permissions::VIEW_CHANNEL | Permissions::READ_MESSAGE_HISTORY;
	assert!(can_read_history(view_history, ChannelType::GuildText));
	assert!(!can_read_history(
		Permissions::VIEW_CHANNEL,
		ChannelType::GuildText
	));
	assert!(!can_read_history(
		Permissions::READ_MESSAGE_HISTORY,
		ChannelType::GuildText
	));
	assert!(!can_read_history(view_history, ChannelType::GuildVoice));
	assert!(can_read_history(
		view_history | Permissions::CONNECT,
		ChannelType::GuildVoice
	));
	// スレッドは親の権限で判定するため、接続の権限は要らない
	assert!(can_read_history(view_history, ChannelType::PublicThread));
}

/// `Debug` の表示に署名付きの URL を出さないこと。
#[test]
fn debug_hides_signed_url() {
	let shown = format!("{:?}", att(Some("audio/mpeg"), "a.mp3"));
	assert!(!shown.contains("cdn.discordapp.com"), "{shown}");
	assert!(!shown.contains("hm=abc"), "{shown}");
	assert!(shown.contains("a.mp3"), "{shown}");
}

/// 権限を計算できなければ `Unknown`、満たせば `Allowed`、満たさなければ `Denied` にすること。
#[test]
fn history_access_has_three_states() {
	let read = Permissions::VIEW_CHANNEL | Permissions::READ_MESSAGE_HISTORY;
	assert_eq!(
		history_access_from(Some(read), ChannelType::GuildText),
		HistoryAccess::Allowed
	);
	assert_eq!(
		history_access_from(Some(Permissions::VIEW_CHANNEL), ChannelType::GuildText),
		HistoryAccess::Denied
	);
	// ボイスチャンネルのテキストは接続の権限も要る
	assert_eq!(
		history_access_from(Some(read), ChannelType::GuildVoice),
		HistoryAccess::Denied
	);
	assert_eq!(
		history_access_from(None, ChannelType::GuildText),
		HistoryAccess::Unknown
	);
}

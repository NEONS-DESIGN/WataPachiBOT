//! `TrackKey` の音源の種類の判定と、添付の識別子の組み立て。

use twilight_model::id::Id;
use watapachi_bot::domain::{TrackKey, TrackKind};

#[test]
fn kind_is_decided_by_the_shape() {
	assert_eq!(TrackKey("dQw4w9WgXcQ".into()).kind(), TrackKind::YouTube);
	assert_eq!(
		TrackKey("https://artist.bandcamp.com/track/song".into()).kind(),
		TrackKind::Bandcamp
	);
	assert_eq!(
		TrackKey("discord:1/2/3".into()).kind(),
		TrackKind::Attachment
	);
	assert_eq!(
		TrackKey("https://example.com/a.mp3".into()).kind(),
		TrackKind::Direct
	);
	// bandcamp.com の曲でないパスは直リンク
	assert_eq!(
		TrackKey("https://artist.bandcamp.com/album/x".into()).kind(),
		TrackKind::Direct
	);
	// 11 文字でも ':' や '/' を含めば YouTube ではない
	assert_eq!(TrackKey("https://a.b".into()).kind(), TrackKind::Direct);
}

#[test]
fn only_attachments_and_direct_links_are_user_files() {
	assert!(TrackKind::Attachment.is_user_file());
	assert!(TrackKind::Direct.is_user_file());
	assert!(!TrackKind::YouTube.is_user_file());
	assert!(!TrackKind::Bandcamp.is_user_file());
}

#[test]
fn attachment_key_round_trips() {
	let key = TrackKey::attachment(Id::new(10), Id::new(20), Id::new(30));
	assert_eq!(key.0, "discord:10/20/30");
	let parts = key.attachment_parts().expect("添付の識別子として読める");
	assert_eq!(
		(
			parts.channel.get(),
			parts.message.get(),
			parts.attachment.get()
		),
		(10, 20, 30)
	);
	assert!(TrackKey("discord:1/x/3".into())
		.attachment_parts()
		.is_none());
}

#[test]
fn log_label_drops_the_query_of_direct_urls() {
	assert_eq!(
		TrackKey("https://e.com/a.mp3?sig=abc".into()).log_label(),
		"https://e.com/a.mp3"
	);
	assert_eq!(TrackKey("dQw4w9WgXcQ".into()).log_label(), "dQw4w9WgXcQ");
}

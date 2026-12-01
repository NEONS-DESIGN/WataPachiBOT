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
fn niconico_track_kind() {
	for key in [
		"https://www.nicovideo.jp/watch/sm9",
		"https://www.nicovideo.jp/watch/so123",
		"https://www.nicovideo.jp/watch/nm2829323",
	] {
		assert_eq!(TrackKey(key.into()).kind(), TrackKind::Niconico, "{key}");
	}
	// 動画 ID だけでは ニコニコ動画の識別子ではない
	assert_ne!(TrackKey("sm9".into()).kind(), TrackKind::Niconico);
	// 11 文字の動画 ID は今までどおり YouTube
	assert_eq!(TrackKey("dQw4w9WgXcQ".into()).kind(), TrackKind::YouTube);
	// 形が違うものは ニコニコ動画にしない
	for key in [
		"https://www.nicovideo.jp/watch/lv123",
		"https://www.nicovideo.jp/watch/sm",
		"https://www.nicovideo.jp/watch/SM9",
		"https://www.nicovideo.jp/watch/sm9?x=1",
	] {
		assert_ne!(TrackKey(key.into()).kind(), TrackKind::Niconico, "{key}");
	}
}

#[test]
fn soundcloud_kind_is_decided_by_the_shape() {
	for key in [
		"https://soundcloud.com/forss/flickermood",
		"https://soundcloud.com/forss/flickermood/s-AbC123",
		"https://api-v2.soundcloud.com/tracks/1378971022",
		"https://api-v2.soundcloud.com/tracks/1378971022?secret_token=s-XyZ",
	] {
		assert_eq!(TrackKey(key.into()).kind(), TrackKind::SoundCloud, "{key}");
	}
	// 曲の形でないものは今までどおり直リンク
	for key in [
		"https://soundcloud.com/forss",
		"https://soundcloud.com/forss/likes",
		"https://soundcloud.com/leviryan/sets/out-of-spite",
		"https://api-v2.soundcloud.com/tracks/abc",
		"https://api-v2.soundcloud.com/users/1",
	] {
		assert_eq!(TrackKey(key.into()).kind(), TrackKind::Direct, "{key}");
	}
}

#[test]
fn log_label_masks_the_private_soundcloud_token() {
	assert_eq!(
		TrackKey("https://soundcloud.com/forss/flickermood/s-AbC123".into()).log_label(),
		"https://soundcloud.com/forss/flickermood/s-***"
	);
	assert_eq!(
		TrackKey("https://api-v2.soundcloud.com/tracks/1?secret_token=s-XyZ".into()).log_label(),
		"https://api-v2.soundcloud.com/tracks/1"
	);
	assert_eq!(
		TrackKey("https://soundcloud.com/forss/flickermood".into()).log_label(),
		"https://soundcloud.com/forss/flickermood"
	);
}

#[test]
fn soundcloud_names_are_validated() {
	for key in [
		"https://soundcloud.com/a.b/c",
		"https://soundcloud.com/a/c%20d",
		"https://soundcloud.com/x:y/z",
		"https://soundcloud.com/forss/flickermood/s-",
		"https://soundcloud.com/forss/flickermood/s-a.b",
	] {
		assert_eq!(TrackKey(key.into()).kind(), TrackKind::Direct, "{key}");
	}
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

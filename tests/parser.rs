//! コマンド解析の試験。

use twilight_model::id::Id;
use watapachi_bot::commands::{parse, ParseError, ParsedCommand, SettingCommand};
use watapachi_bot::config::LimitsConfig;
use watapachi_bot::domain::AttachmentRef;
use watapachi_bot::gateway::route::AttachmentSummary;
use watapachi_bot::guild::message::{ClearRange, GuildCommand};
use watapachi_bot::guild::query::{self, Query};
use watapachi_bot::lang::Lang;

/// 添付の無いメッセージの要約。
fn no_attachments() -> AttachmentSummary {
	AttachmentSummary::default()
}

/// ファイル名だけを指定した、音声の拡張子で判定される添付。
fn att(filename: &str) -> AttachmentRef {
	AttachmentRef {
		channel: Id::new(1),
		message: Id::new(2),
		id: Id::new(3),
		filename: filename.to_owned(),
		title: None,
		content_type: None,
		size: 100,
		url: "https://cdn.discordapp.com/attachments/1/2/a.mp3?ex=6750a1b2&is=0&hm=x".to_owned(),
		duration_secs: None,
	}
}

#[test]
fn play_without_args_uses_audio_attachments() {
	let summary = AttachmentSummary {
		audio: vec![att("a.mp3"), att("b.flac")],
		others: 1,
	};
	let parsed = parse("?", "?p", &limits(), &summary).unwrap().unwrap();
	assert!(
		matches!(parsed, ParsedCommand::Guild(GuildCommand::PlayAttachments { ref attachments }) if attachments.len() == 2)
	);
	// 添付の順を保つ
	let ParsedCommand::Guild(GuildCommand::PlayAttachments { attachments }) = parsed else {
		unreachable!();
	};
	let names: Vec<&str> = attachments.iter().map(|a| a.filename.as_str()).collect();
	assert_eq!(names, ["a.mp3", "b.flac"]);
	// 別名と、空の囲みだけの引数も同じ
	for text in ["?play", "?P   ", "?p <>"] {
		assert!(
			matches!(
				parse("?", text, &limits(), &summary),
				Some(Ok(ParsedCommand::Guild(
					GuildCommand::PlayAttachments { .. }
				)))
			),
			"{text}"
		);
	}
}

#[test]
fn play_without_args_and_only_other_attachments_is_not_audio() {
	let summary = AttachmentSummary {
		audio: vec![],
		others: 2,
	};
	assert_eq!(
		parse("?", "?p", &limits(), &summary).unwrap().unwrap_err(),
		ParseError::AttachmentNotAudio
	);
}

#[test]
fn play_with_args_ignores_attachments() {
	let summary = AttachmentSummary {
		audio: vec![att("a.mp3")],
		others: 0,
	};
	let parsed = parse("?", "?p https://youtu.be/dQw4w9WgXcQ", &limits(), &summary)
		.unwrap()
		.unwrap();
	assert!(matches!(
		parsed,
		ParsedCommand::Guild(GuildCommand::Play { .. })
	));
}

/// 添付を見るのは `?p` だけ。ほかのコマンドの解析は添付で変わらない。
#[test]
fn other_commands_ignore_attachments() {
	let summary = AttachmentSummary {
		audio: vec![att("a.mp3")],
		others: 3,
	};
	for text in ["?skip", "?clear", "?vol 50", "?pnow", "?help", "?unknown"] {
		assert_eq!(
			parse("?", text, &limits(), &summary),
			parse("?", text, &limits(), &no_attachments()),
			"{text}"
		);
	}
}

/// 添付の識別子は利用者の文から作られない。`discord:` の形の引数は、添付でない検索語になる。
#[test]
fn attachment_key_text_is_a_search() {
	let text = "discord:1/2/3";
	assert_eq!(
		parse("?", &format!("?p {text}"), &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::Play {
			query: text.into()
		})))
	);
	assert_eq!(query::classify(text), Query::Search(text.into()));
}

/// 試験用の上限値。
fn limits() -> LimitsConfig {
	LimitsConfig {
		queue_limit_max: 10000,
		playlist_limit_max: 500,
		alone_timeout_max_secs: 600,
		actor_mailbox: 64,
		actor_idle_timeout_secs: 60,
	}
}

fn usage(key: &'static str) -> Option<Result<ParsedCommand, ParseError>> {
	Some(Err(ParseError::Usage { usage: key }))
}

#[test]
fn parses_play_query_with_spaces() {
	assert_eq!(
		parse("?", "?p  yoasobi 夜に駆ける ", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::Play {
			query: "yoasobi 夜に駆ける".into()
		})))
	);
}

#[test]
fn play_keeps_case_of_query() {
	assert_eq!(
		parse("?", "?P Hello World", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::Play {
			query: "Hello World".into()
		})))
	);
}

#[test]
fn ignores_non_commands() {
	for text in ["?", "??", "? p", "?unknown", "hello", "", "？p x"] {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			None,
			"{text}"
		);
	}
}

#[test]
fn case_insensitive_names() {
	assert!(matches!(
		parse("?", "?SKIP", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::Skip)))
	));
}

#[test]
fn simple_commands_and_extra_text_ignored() {
	let cases = [
		("?help", ParsedCommand::Help),
		("?pause", ParsedCommand::Guild(GuildCommand::Pause)),
		("?resume", ParsedCommand::Guild(GuildCommand::Resume)),
		("?replay", ParsedCommand::Guild(GuildCommand::Replay)),
		("?skip now", ParsedCommand::Guild(GuildCommand::Skip)),
		("?qlist", ParsedCommand::QueueList),
		("?loop", ParsedCommand::Guild(GuildCommand::ToggleLoop)),
		("?sh", ParsedCommand::Guild(GuildCommand::Shuffle)),
		("?history", ParsedCommand::History),
		("?move", ParsedCommand::Guild(GuildCommand::Move)),
		("?rejoin", ParsedCommand::Guild(GuildCommand::Rejoin)),
		("?leave", ParsedCommand::Guild(GuildCommand::Leave)),
	];
	for (text, expected) in cases {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			Some(Ok(expected)),
			"{text}"
		);
	}
}

/// 別名は元の名前と同じコマンドになり、大文字小文字を区別しないこと。
#[test]
fn aliases_match_original_commands() {
	let pairs = [
		("?p 曲名", "?play 曲名"),
		("?pause", "?ps"),
		("?resume", "?rs"),
		("?replay", "?rp"),
		("?skip", "?s"),
		("?qlist", "?ql"),
		("?pnow 2", "?pn 2"),
		("?pnow", "?pn"),
		("?sh", "?shuffle"),
		("?vol 80", "?volume 80"),
		("?vol", "?volume"),
		("?rejoin", "?rj"),
		("?p", "?PLAY"),
		("?skip", "?S"),
	];
	for (original, alias) in pairs {
		let expected = parse("?", original, &limits(), &no_attachments());
		assert!(expected.is_some(), "{original}");
		assert_eq!(
			parse("?", alias, &limits(), &no_attachments()),
			expected,
			"{alias}"
		);
	}
}

#[test]
fn clear_forms() {
	let clear = |range| Some(Ok(ParsedCommand::Guild(GuildCommand::Clear { range })));
	assert_eq!(
		parse("?", "?clear", &limits(), &no_attachments()),
		clear(ClearRange::All)
	);
	assert_eq!(
		parse("?", "?clear 5", &limits(), &no_attachments()),
		clear(ClearRange::First(5))
	);
	assert_eq!(
		parse("?", "?clear 4 8", &limits(), &no_attachments()),
		clear(ClearRange::Range { start: 4, end: 8 })
	);
	for text in [
		"?clear 8 4",
		"?clear 0",
		"?clear x",
		"?clear 1 2 3",
		"?clear 0 3",
	] {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			usage("help.usage_clear"),
			"{text}"
		);
	}
}

#[test]
fn pnow_forms() {
	assert_eq!(
		parse("?", "?pnow 3", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::PlayNow { index: 3 })))
	);
	for text in ["?pnow", "?pnow 0", "?pnow x", "?pnow +2"] {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			usage("help.usage_pnow"),
			"{text}"
		);
	}
}

#[test]
fn vol_forms() {
	assert_eq!(
		parse("?", "?vol 80", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::SetVolume {
			percent: 80
		})))
	);
	// 範囲の判定はアクター側。u16 に収まれば通す
	assert_eq!(
		parse("?", "?vol 500", &limits(), &no_attachments()),
		Some(Ok(ParsedCommand::Guild(GuildCommand::SetVolume {
			percent: 500
		})))
	);
	for text in ["?vol", "?vol x", "?vol 70000", "?vol -1", "?vol +80"] {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			usage("help.usage_vol"),
			"{text}"
		);
	}
}

#[test]
fn purge_is_not_a_command() {
	// 必要な権限を減らすため削除した。未知のコマンドとして扱う
	for text in ["?purge", "?purge 10"] {
		assert_eq!(
			parse("?", text, &limits(), &no_attachments()),
			None,
			"{text}"
		);
	}
}

#[test]
fn setting_admin_mentions() {
	let add = |text: &str| parse("?", text, &limits(), &no_attachments());
	for text in [
		"?setting admin add <@123>",
		"?setting admin add <@!123>",
		"?setting admin add 123",
	] {
		assert_eq!(
			add(text),
			Some(Ok(ParsedCommand::Setting(SettingCommand::AdminAdd(
				Id::new(123)
			)))),
			"{text}"
		);
	}
	assert_eq!(
		add("?setting admin remove <@123>"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::AdminRemove(
			Id::new(123)
		))))
	);
	for text in [
		"?setting admin add <@&123>",
		"?setting admin add abc",
		"?setting admin add 0",
		"?setting admin add",
		"?setting admin",
		"?setting",
		"?setting foo",
	] {
		assert_eq!(add(text), usage("help.usage_setting"), "{text}");
	}
}

#[test]
fn setting_limits_ranges() {
	let p = |text: &str| parse("?", text, &limits(), &no_attachments());
	assert_eq!(
		p("?setting limit queue 10000"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::QueueLimit(
			10000
		))))
	);
	assert_eq!(
		p("?setting limit queue 10001"),
		Some(Err(ParseError::OutOfRange { min: 1, max: 10000 }))
	);
	assert_eq!(
		p("?setting limit playlist 500"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::PlaylistLimit(
			500
		))))
	);
	assert_eq!(
		p("?setting limit playlist 0"),
		Some(Err(ParseError::OutOfRange { min: 1, max: 500 }))
	);
	assert_eq!(
		p("?setting autoleave 0"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::AutoLeave(0))))
	);
	assert_eq!(
		p("?setting autoleave 601"),
		Some(Err(ParseError::OutOfRange { min: 0, max: 600 }))
	);
	assert_eq!(p("?setting limit queue x"), usage("help.usage_setting"));
	assert_eq!(p("?setting limit foo 3"), usage("help.usage_setting"));
	assert_eq!(p("?setting autoleave"), usage("help.usage_setting"));
}

#[test]
fn play_without_query_is_usage() {
	assert_eq!(
		parse("?", "?p", &limits(), &no_attachments()),
		usage("help.usage_p")
	);
	assert_eq!(
		parse("?", "?p   ", &limits(), &no_attachments()),
		usage("help.usage_p")
	);
}

#[test]
fn play_with_only_empty_brackets_is_usage() {
	assert_eq!(
		parse("?", "?p <>", &limits(), &no_attachments()),
		usage("help.usage_p")
	);
	assert_eq!(
		parse("?", "?p < >", &limits(), &no_attachments()),
		usage("help.usage_p")
	);
}

#[test]
fn custom_prefix() {
	assert!(parse("!!", "!!skip", &limits(), &no_attachments()).is_some());
	assert!(parse("!!", "?skip", &limits(), &no_attachments()).is_none());
}

#[test]
fn setting_lang() {
	let parse_text = |text: &str| parse("?", text, &limits(), &no_attachments());
	assert_eq!(
		parse_text("?setting lang en"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::Lang(Lang::En))))
	);
	assert_eq!(
		parse_text("?setting lang JA"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::Lang(Lang::Ja))))
	);
	for text in ["?setting lang fr", "?setting lang", "?setting lang en ja"] {
		assert_eq!(parse_text(text), usage("help.usage_setting"), "{text}");
	}
}

/// サブコマンドはコマンド名と同じく大文字と小文字を区別しないこと。値に `+` は付けられないこと。
#[test]
fn setting_subcommands_ignore_case() {
	let p = |text: &str| parse("?", text, &limits(), &no_attachments());
	assert_eq!(
		p("?SETTING Lang EN"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::Lang(Lang::En))))
	);
	assert_eq!(
		p("?setting Limit Queue 10"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::QueueLimit(10))))
	);
	assert_eq!(
		p("?setting AutoLeave 0"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::AutoLeave(0))))
	);
	assert_eq!(
		p("?setting Admin ADD <@123>"),
		Some(Ok(ParsedCommand::Setting(SettingCommand::AdminAdd(
			Id::new(123)
		))))
	);
	assert_eq!(p("?setting limit queue +10"), usage("help.usage_setting"));
}

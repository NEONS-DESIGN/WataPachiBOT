//! 設定とメッセージの読み込みに関する統合テスト。
//! - config.example.toml が既定値で読めること
//! - 不正な設定を読み込み時に拒否すること
//! - メッセージの必須キー検査と置換

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use watapachi_bot::audio::limits::VoiceLimits;
use watapachi_bot::config::{
	ActivityKind, Config, ConfigError, HlsSourceConfig, ProcessPriority,
	DEFAULT_ACCESS_CHECK_TIMEOUT_SECS, DEFAULT_ACTIVITY_KIND, DEFAULT_BOT_PRIORITY,
	DEFAULT_IMAGE_RECHECK_SECS, DEFAULT_INTERACTIVE_QUEUE_LIMIT, DEFAULT_LEAVE_CONFIRM_TIMEOUT_MS,
	DEFAULT_LINGER_SECS, DEFAULT_MENTION_REPLY_INTERVAL_SECS, DEFAULT_PING_TIMEOUT_SECS,
	DEFAULT_QUEUE_WAIT_TIMEOUT_SECS, DEFAULT_SKIP_STREAK_RESET_SECS, DEFAULT_WORKER_PRIORITY,
	MAX_DURATION_SECS, MAX_IMAGE_RECHECK_SECS, MAX_INTERACTIVE_QUEUE_LIMIT,
	MAX_LEAVE_CONFIRM_TIMEOUT_MS, MAX_RESTORE_STAGGER_MS, MAX_SHUTDOWN_TIMEOUT_SECS,
	MAX_WORKER_COUNT,
};
use watapachi_bot::lang::Lang;
use watapachi_bot::messages::{Messages, NoticeColor, FIELD_KEYS, NOTICE_KEYS, TEXT_KEYS};
use watapachi_bot::ui::embed::FIELD_VALUE_LIMIT;

/// リポジトリ直下のパスを返す。
fn root(rel: &str) -> PathBuf {
	Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
}

/// config.example.toml を読み、文字列で返す。
fn example_text() -> String {
	std::fs::read_to_string(root("config.example.toml")).unwrap()
}

/// 文字列を一時ファイルへ書いて Config::load に渡す。
fn load_text(text: &str) -> Result<Config, ConfigError> {
	let dir = tempfile::tempdir().unwrap();
	let path = dir.path().join("config.toml");
	std::fs::write(&path, text).unwrap();
	Config::load(&path)
}

#[test]
fn example_config_loads_with_spec_defaults() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.playback.chunk_size_bytes, 1_048_576);
	assert_eq!(config.worker.worker_count, 2);
	assert_eq!(config.defaults.queue_limit, 5000);
	assert_eq!(config.bot.prefix, "?");
	assert_eq!(config.restore.stagger_ms, 500);
	assert_eq!(
		config.paths.worker_python,
		Path::new("worker/.venv/Scripts/python.exe")
	);
	assert_eq!(config.paths.worker_script, Path::new("worker/worker.py"));
	assert_eq!(
		config.playback.pipe_format,
		"bestaudio[acodec=opus]/bestaudio/best"
	);
}

#[test]
fn unknown_key_is_rejected() {
	let text = format!("{}\n[bot_extra]\nfoo = 1\n", example_text());
	assert!(matches!(load_text(&text), Err(ConfigError::Parse { .. })));
	let text = example_text().replace("prefix = \"?\"", "prefix = \"?\"\nunknown_key = 1");
	assert!(matches!(load_text(&text), Err(ConfigError::Parse { .. })));
}

#[test]
fn zero_worker_count_is_rejected() {
	let text = example_text().replace("worker_count = 2", "worker_count = 0");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "worker.worker_count"),
		other => panic!("unexpected: {other:?}"),
	}
}

/// 例の設定のうち、`key = ` で始まる行 (1 行だけあること) を `key = value` に置き換えた文字列を返す。
///
/// # 例
/// `let text = replace_line("timeout_secs", 600);`
fn replace_line(key: &str, value: impl std::fmt::Display) -> String {
	let prefix = format!("{key} = ");
	let example = example_text();
	let lines: Vec<String> = example
		.lines()
		.map(|line| {
			if line.starts_with(&prefix) {
				format!("{prefix}{value}")
			} else {
				line.to_string()
			}
		})
		.collect();
	assert_eq!(
		example.lines().filter(|l| l.starts_with(&prefix)).count(),
		1,
		"例の設定に {key} の行が 1 つだけあること"
	);
	lines.join("\n")
}

#[test]
fn worker_count_above_max_is_rejected() {
	let text = replace_line("worker_count", MAX_WORKER_COUNT);
	assert_eq!(
		load_text(&text).unwrap().worker.worker_count,
		MAX_WORKER_COUNT
	);
	let text = replace_line("worker_count", MAX_WORKER_COUNT + 1);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "worker.worker_count"),
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn restore_stagger_above_max_is_rejected() {
	let text = replace_line("stagger_ms", MAX_RESTORE_STAGGER_MS);
	assert_eq!(
		load_text(&text).unwrap().restore.stagger_ms,
		MAX_RESTORE_STAGGER_MS
	);
	let text = replace_line("stagger_ms", MAX_RESTORE_STAGGER_MS + 1);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "restore.stagger_ms"),
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn shutdown_timeout_is_bounded() {
	// 行頭が "timeout_secs = " の行は [shutdown] だけにある
	let replace = |value: u64| replace_line("timeout_secs", value);
	assert_eq!(
		load_text(&replace(MAX_SHUTDOWN_TIMEOUT_SECS))
			.unwrap()
			.shutdown
			.timeout_secs,
		MAX_SHUTDOWN_TIMEOUT_SECS
	);
	// TOML の整数の上限は i64::MAX
	let toml_max = u64::try_from(i64::MAX).unwrap();
	for value in [0, MAX_SHUTDOWN_TIMEOUT_SECS + 1, toml_max] {
		match load_text(&replace(value)) {
			Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "shutdown.timeout_secs"),
			other => panic!("{value}: unexpected: {other:?}"),
		}
	}
}

#[test]
fn rate_limit_backoff_max_must_not_be_below_base() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.worker.rate_limit_backoff_secs, 5);
	assert_eq!(config.worker.rate_limit_backoff_max_secs, 60);

	let text = example_text().replace(
		"rate_limit_backoff_max_secs = 60",
		"rate_limit_backoff_max_secs = 4",
	);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => {
			assert_eq!(key, "worker.rate_limit_backoff_max_secs")
		}
		other => panic!("unexpected: {other:?}"),
	}
	let text = example_text().replace(
		"rate_limit_backoff_secs = 5 ",
		"rate_limit_backoff_secs = 0 ",
	);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => {
			assert_eq!(key, "worker.rate_limit_backoff_secs")
		}
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn prefetch_reserved_must_be_less_than_worker_count() {
	let text = example_text().replace(
		"prefetch_reserved_workers = 1",
		"prefetch_reserved_workers = 2",
	);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => {
			assert_eq!(key, "worker.prefetch_reserved_workers")
		}
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn worker_timeouts_are_validated() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.worker.startup_timeout_secs, 60);
	let text = example_text().replace("startup_timeout_secs = 60 ", "startup_timeout_secs = 0 ");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "worker.startup_timeout_secs"),
		other => panic!("unexpected: {other:?}"),
	}
	// ワーカーの持ち時間 (余裕を引いた値) が 1 秒以上残らない上限は拒否する
	let margin = watapachi_bot::resolver::pool::REQUEST_BUDGET_MARGIN_SECS;
	let text = example_text().replace(
		"resolve_timeout_secs = 30 ",
		&format!("resolve_timeout_secs = {margin} "),
	);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "worker.resolve_timeout_secs"),
		other => panic!("unexpected: {other:?}"),
	}
	let text = example_text().replace(
		"resolve_timeout_secs = 30 ",
		&format!("resolve_timeout_secs = {} ", margin + 1),
	);
	assert!(load_text(&text).is_ok());
}

#[test]
fn skip_streak_limit_must_be_positive() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.playback.skip_streak_limit, 3);
	let text = example_text().replace("skip_streak_limit = 3 ", "skip_streak_limit = 0 ");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "playback.skip_streak_limit"),
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn skip_streak_reset_is_checked_and_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.playback.skip_streak_reset_secs, 30);
	assert_eq!(
		invalid_key(&replace_line("skip_streak_reset_secs", 0)).as_deref(),
		Some("playback.skip_streak_reset_secs")
	);
	// この項目より前に作った config.toml も読める
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("skip_streak_reset_secs = "))
		.map(|line| format!("{line}\n"))
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(
		config.playback.skip_streak_reset_secs,
		DEFAULT_SKIP_STREAK_RESET_SECS
	);
	assert_eq!(DEFAULT_SKIP_STREAK_RESET_SECS, 30);
}

#[test]
fn linger_is_checked_and_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.playback.linger_secs, 30);
	// 0 はすぐ退出する (今までの動き)
	assert_eq!(invalid_key(&replace_line("linger_secs", 0)), None);
	assert_eq!(
		invalid_key(&replace_line("linger_secs", MAX_DURATION_SECS + 1)).as_deref(),
		Some("playback.linger_secs")
	);
	// この項目より前に作った config.toml も読める
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("linger_secs = "))
		.map(|line| format!("{line}\n"))
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(config.playback.linger_secs, DEFAULT_LINGER_SECS);
	assert_eq!(DEFAULT_LINGER_SECS, 30);
}

#[test]
fn image_recheck_is_checked_and_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.ui.image_recheck_secs, 5);
	// 0 は確かめない
	assert_eq!(invalid_key(&replace_line("image_recheck_secs", 0)), None);
	assert_eq!(
		invalid_key(&replace_line("image_recheck_secs", MAX_IMAGE_RECHECK_SECS)),
		None
	);
	assert_eq!(
		invalid_key(&replace_line(
			"image_recheck_secs",
			MAX_IMAGE_RECHECK_SECS + 1
		))
		.as_deref(),
		Some("ui.image_recheck_secs")
	);
	// この項目より前に作った config.toml も読める
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("image_recheck_secs = "))
		.map(|line| {
			format!(
				"{line}
"
			)
		})
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(config.ui.image_recheck_secs, DEFAULT_IMAGE_RECHECK_SECS);
	assert_eq!(DEFAULT_IMAGE_RECHECK_SECS, 5);
}

#[test]
fn track_days_must_cover_search_days() {
	assert_eq!(invalid_key(&replace_line("track_days", 30)), None);
	assert_eq!(
		invalid_key(&replace_line("track_days", 29)).as_deref(),
		Some("cache.track_days")
	);
	assert_eq!(
		invalid_key(&replace_line("track_days", 0)).as_deref(),
		Some("cache.track_days")
	);
}

#[test]
fn missing_message_key_fails_at_load() {
	let dir = tempfile::tempdir().unwrap();
	let path = dir.path().join("ja.toml");
	std::fs::write(&path, "[play]\nqueued = \"x\"\n").unwrap();
	assert!(matches!(
		Messages::load(&path),
		Err(ConfigError::MissingMessageKey { .. })
	));
}

#[test]
fn bundled_messages_load() {
	Messages::load(&root("messages/ja.toml")).unwrap();
}

#[test]
fn render_replaces_named_arguments() {
	let messages = Messages::load(&root("messages/ja.toml")).unwrap();
	let out = messages.render("ui.footer_requester", &[("name", "{artist} - song")]);
	assert!(out.contains("{artist} - song"));
	assert!(!out.contains("{name}"));
	// 値の中の {x} は再置換しない
	let out = messages.render("ui.footer_requester", &[("name", "{x}"), ("x", "NG")]);
	assert!(out.contains("{x}"));
	assert!(!out.contains("NG"));
}

/// 同梱の ja.toml の `from` を `to` に置き換えて読み込む。
fn load_messages_replacing(from: &str, to: &str) -> Result<Messages, ConfigError> {
	let text = std::fs::read_to_string(root("messages/ja.toml")).unwrap();
	assert!(text.contains(from), "置き換え元が無い: {from}");
	let dir = tempfile::tempdir().unwrap();
	let path = dir.path().join("ja.toml");
	std::fs::write(&path, text.replacen(from, to, 1)).unwrap();
	Messages::load(&path)
}

/// 同梱の ja.toml にある control.paused の行。
const PAUSED_LINE: &str =
	"paused = { title = \"⏸️ 一時停止\", text = \"再生を一時停止しました。\", color = \"yellow\" }";

#[test]
fn messages_notice_has_title_text_color() {
	let m = Messages::load(&root("messages/ja.toml")).unwrap();
	let n = m.notice("control.paused", &[]);
	assert_eq!(n.title.as_deref(), Some("⏸️ 一時停止"));
	assert_eq!(n.text.as_deref(), Some("再生を一時停止しました。"));
	assert_eq!(n.color, NoticeColor::Yellow);
	assert_eq!(n.admin, None);
}

#[test]
fn messages_notice_replaces_args_in_all_parts() {
	let m = Messages::load(&root("messages/ja.toml")).unwrap();
	let n = m.notice("control.volume", &[("percent", "50")]);
	assert_eq!(
		n.title.as_deref(),
		Some("🔊 再生音量を 50% に設定しました。")
	);
	assert_eq!(n.text, None);
	let n = m.notice("error.rate_limited_lookup", &[]);
	assert!(n.admin.is_some());
}

#[test]
fn messages_unknown_notice_key_is_safe() {
	let m = Messages::load(&root("messages/ja.toml")).unwrap();
	let n = m.notice("no.such", &[]);
	assert_eq!(n.text.as_deref(), Some("no.such"));
	assert_eq!(n.color, NoticeColor::Red);
}

#[test]
fn messages_reject_bad_color() {
	let bad = PAUSED_LINE.replace("yellow", "pink");
	assert!(matches!(
		load_messages_replacing(PAUSED_LINE, &bad),
		Err(ConfigError::InvalidMessage { key, .. }) if key == "control.paused"
	));
}

#[test]
fn messages_reject_notice_without_title_and_text() {
	assert!(matches!(
		load_messages_replacing(PAUSED_LINE, "paused = { color = \"yellow\" }"),
		Err(ConfigError::InvalidMessage { key, .. }) if key == "control.paused"
	));
}

#[test]
fn messages_reject_string_for_notice_key() {
	assert!(matches!(
		load_messages_replacing(PAUSED_LINE, "paused = \"一時停止しました。\""),
		Err(ConfigError::InvalidMessage { key, .. }) if key == "control.paused"
	));
}

#[test]
fn messages_fields_for_help_page() {
	let m = Messages::load(&root("messages/ja.toml")).unwrap();
	let fields = m.fields("help.page_1", &[("prefix", "?")]);
	assert_eq!(
		fields.first().map(|(n, v)| (n.as_str(), v.as_str())),
		Some(("?help", "このヘルプ画面を表示します。"))
	);
	assert!(m.fields("no.such", &[]).is_empty());
}

#[test]
fn messages_every_notice_key_renders() {
	let m = Messages::load(&root("messages/ja.toml")).unwrap();
	for key in NOTICE_KEYS {
		let n = m.notice(key, &[]);
		assert!(n.title.is_some() || n.text.is_some(), "{key}");
		assert_ne!(n.text.as_deref(), Some(*key), "{key} が表に無い");
	}
}

#[test]
fn available_wait_max_secs_is_loaded() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.playback.available_wait_max_secs, 60);
	let text = example_text().replace(
		"available_wait_max_secs = 60 ",
		"available_wait_max_secs = 0 ",
	);
	assert_eq!(
		load_text(&text).unwrap().playback.available_wait_max_secs,
		0
	);
}

#[test]
fn ui_section_is_loaded_and_validated() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(
		config.ui.thumbnail_url,
		"https://i.ytimg.com/vi/{id}/hqdefault.jpg"
	);
	assert_eq!(config.ui.pagination_timeout_secs, 120);

	let text = example_text().replace(
		"pagination_timeout_secs = 120",
		"pagination_timeout_secs = 0",
	);
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "ui.pagination_timeout_secs"),
		other => panic!("unexpected: {other:?}"),
	}
	let text = example_text().replace("/vi/{id}/", "/vi/x/");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "ui.thumbnail_url"),
		other => panic!("unexpected: {other:?}"),
	}
}

#[test]
fn gateway_section_is_loaded_and_validated() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.gateway.ready_wait_secs, 30);
	assert_eq!(config.gateway.event_send_timeout_secs, 5);

	let text = example_text().replace("ready_wait_secs = 30", "ready_wait_secs = 0");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "gateway.ready_wait_secs"),
		other => panic!("unexpected: {other:?}"),
	}
	let text = example_text().replace("event_send_timeout_secs = 5", "event_send_timeout_secs = 0");
	match load_text(&text) {
		Err(ConfigError::Invalid { key, .. }) => {
			assert_eq!(key, "gateway.event_send_timeout_secs")
		}
		other => panic!("unexpected: {other:?}"),
	}
}

/// 設定を読み、`Invalid` の項目名を返す。読めたら None。
fn invalid_key(text: &str) -> Option<String> {
	match load_text(text) {
		Ok(_) => None,
		Err(ConfigError::Invalid { key, .. }) => Some(key),
		Err(other) => panic!("unexpected: {other:?}"),
	}
}

/// 例の設定の 1 行だけ差し替えた設定が、誤りの項目名 `key` で拒否されること (None なら受理されること) を確かめる。
fn assert_line_verdict(name: &str, value: &str, key: Option<&str>) {
	assert_eq!(
		invalid_key(&replace_line(name, value)).as_deref(),
		key,
		"{name} = {value}"
	);
}

#[test]
fn rejects_out_of_range_values() {
	// (行の名前, 差し替える値の TOML 表記, 拒否されるときの項目名)
	let rejected = [
		("time", "\"24:00\"", "update.time"),
		("time", "\"9:00\"", "update.time"),
		("time", "\"12:60\"", "update.time"),
		("time", "\"１２:００\"", "update.time"),
		("time", "\"12:5\"", "update.time"),
		("time", "\"1200\"", "update.time"),
		("volume", "nan", "defaults.volume"),
		("volume", "inf", "defaults.volume"),
		("volume", "-0.01", "defaults.volume"),
		("volume", "1.01", "defaults.volume"),
		("queue_limit", "0", "defaults.queue_limit"),
		("queue_limit", "10001", "defaults.queue_limit"),
		("playlist_limit", "0", "defaults.playlist_limit"),
		("playlist_limit", "5001", "defaults.playlist_limit"),
		("actor_mailbox", "0", "limits.actor_mailbox"),
		("unhealthy_checks", "0", "health.unhealthy_checks"),
		("chunk_size_bytes", "0", "playback.chunk_size_bytes"),
		("chunk_fetch_attempts", "0", "playback.chunk_fetch_attempts"),
		("pipe_format", "\"\"", "playback.pipe_format"),
		("prefix", "\"\"", "bot.prefix"),
	];
	for (name, value, key) in rejected {
		assert_line_verdict(name, value, Some(key));
	}
	// 境界ちょうどの値と、空欄で無効にする update.time は受け付ける
	let accepted = [
		("time", "\"00:00\""),
		("time", "\"23:59\""),
		("time", "\"\""),
		("volume", "0.0"),
		("volume", "1.0"),
		("queue_limit", "1"),
		("queue_limit", "10000"),
		("playlist_limit", "1"),
		("playlist_limit", "5000"),
		("actor_mailbox", "1"),
		("unhealthy_checks", "1"),
		("chunk_size_bytes", "1"),
		("chunk_fetch_attempts", "1"),
	];
	for (name, value) in accepted {
		assert_line_verdict(name, value, None);
	}
}

#[test]
fn durations_are_bounded() {
	// 巨大な値は Instant + Duration があふれる前に拒否する
	let cases = [
		("ready_wait_secs", "gateway.ready_wait_secs"),
		("event_send_timeout_secs", "gateway.event_send_timeout_secs"),
		("pagination_timeout_secs", "ui.pagination_timeout_secs"),
		("startup_timeout_secs", "worker.startup_timeout_secs"),
		("ping_interval_secs", "worker.ping_interval_secs"),
		("ping_timeout_secs", "worker.ping_timeout_secs"),
		("install_timeout_secs", "update.install_timeout_secs"),
		("check_timeout_secs", "update.check_timeout_secs"),
		(
			"chunk_fetch_timeout_secs",
			"playback.chunk_fetch_timeout_secs",
		),
		(
			"url_refresh_margin_secs",
			"playback.url_refresh_margin_secs",
		),
		(
			"available_wait_max_secs",
			"playback.available_wait_max_secs",
		),
		("slow_notice_secs", "playback.slow_notice_secs"),
		("skip_streak_reset_secs", "playback.skip_streak_reset_secs"),
		(
			"position_save_interval_secs",
			"playback.position_save_interval_secs",
		),
		("check_interval_secs", "health.check_interval_secs"),
		("dave_grace_secs", "health.dave_grace_secs"),
		("auto_rejoin_window_secs", "health.auto_rejoin_window_secs"),
		("call_timeout_secs", "voice.call_timeout_secs"),
		("join_timeout_secs", "voice.join_timeout_secs"),
		(
			"access_check_timeout_secs",
			"voice.access_check_timeout_secs",
		),
		("resolve_timeout_secs", "worker.resolve_timeout_secs"),
		(
			"rate_limit_backoff_max_secs",
			"worker.rate_limit_backoff_max_secs",
		),
		("actor_idle_timeout_secs", "limits.actor_idle_timeout_secs"),
	];
	// TOML の整数の上限は i64::MAX
	let toml_max = u64::try_from(i64::MAX).unwrap();
	for (name, key) in cases {
		for value in [MAX_DURATION_SECS + 1, toml_max] {
			assert_eq!(
				invalid_key(&replace_line(name, value)).as_deref(),
				Some(key),
				"{name} = {value}"
			);
		}
	}
	// 上限ちょうどは受け付ける (待機の時間は接続の上限より長い必要がある)
	let config = load_text(&replace_line("ready_wait_secs", MAX_DURATION_SECS)).unwrap();
	assert_eq!(config.gateway.ready_wait_secs, MAX_DURATION_SECS);
	let config = load_text(&replace_line("actor_idle_timeout_secs", MAX_DURATION_SECS)).unwrap();
	assert_eq!(config.limits.actor_idle_timeout_secs, MAX_DURATION_SECS);
}

#[test]
fn actor_idle_timeout_must_exceed_voice_connect_limit() {
	// 例の設定の接続のタスクの上限は (access 3 + 2) + (join 15 + call 10 × 5 + leave_confirm 2 + 2) = 74 秒
	// (call × 5 は、前のセッションの切断の待ち × 2 と、イベントの登録、参加の後のチャンネルの確かめ、失敗した Call の削除。
	// leave_confirm は前の接続の退出の知らせの待ち)
	let config = Config::load(&root("config.example.toml")).unwrap();
	let limits = VoiceLimits::new(&config.voice);
	assert_eq!(limits.connect().as_secs(), 69);
	// 再生と準備の上限は、PipeInput の起動と Call のロックの合計に余裕を足したもの
	assert_eq!(limits.play().as_secs(), 22);
	let connect = (limits.access() + limits.connect()).as_secs();
	assert_eq!(connect, 74);
	assert_eq!(
		invalid_key(&replace_line("actor_idle_timeout_secs", connect)).as_deref(),
		Some("limits.actor_idle_timeout_secs")
	);
	assert_eq!(
		invalid_key(&replace_line("actor_idle_timeout_secs", connect + 1)),
		None
	);
	// 音声の上限を延ばすと、待機の時間も長くする必要がある
	let text = replace_line("join_timeout_secs", 600);
	assert_eq!(
		invalid_key(&text).as_deref(),
		Some("limits.actor_idle_timeout_secs")
	);
}

#[test]
fn ping_timeout_is_checked_and_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.worker.ping_timeout_secs, 10);
	assert_eq!(
		invalid_key(&replace_line("ping_timeout_secs", 0)).as_deref(),
		Some("worker.ping_timeout_secs")
	);
	// この項目より前に作った config.toml も読める
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("ping_timeout_secs = "))
		.map(|line| format!("{line}\n"))
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(config.worker.ping_timeout_secs, DEFAULT_PING_TIMEOUT_SECS);
}

#[test]
fn access_check_timeout_is_checked_and_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.voice.access_check_timeout_secs, 3);
	// アクターの待ちは REST の上限に余裕 (2 秒) を足したもの
	assert_eq!(
		VoiceLimits::new(&config.voice).access(),
		std::time::Duration::from_secs(5)
	);
	assert_eq!(
		invalid_key(&replace_line("access_check_timeout_secs", 0)).as_deref(),
		Some("voice.access_check_timeout_secs")
	);
	// この項目より前に作った config.toml も読める
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("access_check_timeout_secs = "))
		.map(|line| format!("{line}\n"))
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(
		config.voice.access_check_timeout_secs,
		DEFAULT_ACCESS_CHECK_TIMEOUT_SECS
	);
}

#[test]
fn leave_confirm_timeout_defaults_when_omitted() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.voice.leave_confirm_timeout_ms, 2000);
	let omitted: String = example_text()
		.lines()
		.filter(|line| !line.starts_with("leave_confirm_timeout_ms = "))
		.map(|line| {
			format!(
				"{line}
"
			)
		})
		.collect();
	let config = load_text(&omitted).unwrap();
	assert_eq!(
		config.voice.leave_confirm_timeout_ms,
		DEFAULT_LEAVE_CONFIRM_TIMEOUT_MS
	);
	// 上限を超えた値は、この項目の名前で断る
	assert_eq!(
		invalid_key(&replace_line(
			"leave_confirm_timeout_ms",
			MAX_LEAVE_CONFIRM_TIMEOUT_MS + 1
		))
		.as_deref(),
		Some("voice.leave_confirm_timeout_ms")
	);
	assert!(load_text(&replace_line(
		"leave_confirm_timeout_ms",
		MAX_LEAVE_CONFIRM_TIMEOUT_MS
	))
	.is_ok());
}

#[test]
fn update_defaults_are_loaded() {
	let config = Config::load(&root("config.example.toml")).unwrap();
	assert_eq!(config.paths.uv, Path::new("uv"));
	assert_eq!(config.update.packages, "yt-dlp[default,curl-cffi]");
	assert_eq!(config.update.python, "3.14");
	assert_eq!(config.update.check_video, "dQw4w9WgXcQ");
	assert_eq!(config.update.install_timeout_secs, 600);
	assert_eq!(config.update.check_timeout_secs, 90);
}

#[test]
fn invalid_update_settings_are_rejected() {
	let cases = [
		(
			"install_timeout_secs = 600",
			"install_timeout_secs = 0",
			"update.install_timeout_secs",
		),
		(
			"check_timeout_secs = 90",
			"check_timeout_secs = 0",
			"update.check_timeout_secs",
		),
		(
			"packages = \"yt-dlp[default,curl-cffi]\"",
			"packages = \"\"",
			"update.packages",
		),
		(
			"check_video = \"dQw4w9WgXcQ\"",
			"check_video = \"\"",
			"update.check_video",
		),
		("python = \"3.14\"", "python = \"\"", "update.python"),
		("uv = \"uv\"", "uv = \"\"", "paths.uv"),
	];
	for (from, to, key) in cases {
		let text = example_text().replace(from, to);
		assert_ne!(text, example_text(), "{from} が見つからない");
		match load_text(&text) {
			Err(ConfigError::Invalid { key: actual, .. }) => assert_eq!(actual, key),
			other => panic!("{key}: unexpected: {other:?}"),
		}
	}
}

#[test]
fn worker_envs_must_be_a_dedicated_dir() {
	let from = "worker_envs = \"worker/envs\"";
	assert!(example_text().contains(from));
	for bad in [
		"",
		".",
		"./",
		"..",
		"worker/..",
		"../envs",
		"C:\\\\",
		"\\\\",
	] {
		let text = example_text().replace(from, &format!("worker_envs = \"{bad}\""));
		assert_eq!(
			invalid_key(&text).as_deref(),
			Some("paths.worker_envs"),
			"{bad:?}"
		);
	}
	// TOML の基本文字列に入れるため、`\` は 2 つ重ねる
	for good in ["envs", "worker/envs/.", "C:\\\\bot\\\\envs"] {
		let text = example_text().replace(from, &format!("worker_envs = \"{good}\""));
		assert_eq!(invalid_key(&text), None, "{good:?}");
	}
}

#[test]
fn ui_avatar_urls_have_defaults() {
	// 前の版の config.toml (アイコンの URL の雛形が無い) も読める
	let text: String = example_text()
		.lines()
		.filter(|line| !line.contains("avatar_url"))
		.map(|line| format!("{line}\n"))
		.collect();
	let config = load_text(&text).unwrap();
	assert_eq!(
		config.ui.user_avatar_url,
		"https://cdn.discordapp.com/avatars/{user}/{hash}.png"
	);
	assert_eq!(
		config.ui.member_avatar_url,
		"https://cdn.discordapp.com/guilds/{guild}/users/{user}/avatars/{hash}.png"
	);
	assert_eq!(
		config.ui.default_avatar_url,
		"https://cdn.discordapp.com/embed/avatars/{index}.png"
	);
}

#[test]
fn lang_and_activity_have_defaults_when_omitted() {
	let text = example_text()
		.lines()
		.filter(|line| {
			!line.starts_with("lang = ")
				&& !line.starts_with("activity_name = ")
				&& !line.starts_with("activity_type = ")
		})
		.collect::<Vec<_>>()
		.join("\n");
	let config = load_text(&text).unwrap();
	assert_eq!(config.defaults.lang, Lang::Ja);
	assert_eq!(config.bot.activity_name, "{prefix}help");
	assert_eq!(config.bot.activity_type, DEFAULT_ACTIVITY_KIND);
	assert_eq!(DEFAULT_ACTIVITY_KIND, ActivityKind::Listening);
}

/// 見本の設定の `priority_class` の行 (`[bot]` と `[worker]` の 2 つ) を、どちらも `value` にする。
fn replace_priority(value: &str) -> String {
	example_text()
		.lines()
		.map(|line| {
			if line.starts_with("priority_class = ") {
				format!("priority_class = {value}")
			} else {
				line.to_string()
			}
		})
		.collect::<Vec<_>>()
		.join("\n")
}

/// メンションの案内の間隔は、省略すると既定値になり、0 を受け付けること。
#[test]
fn mention_reply_interval_defaults() {
	let omitted = example_text()
		.lines()
		.filter(|line| !line.starts_with("mention_reply_interval_secs = "))
		.collect::<Vec<_>>()
		.join("\n");
	let config = load_text(&omitted).unwrap();
	assert_eq!(
		config.gateway.mention_reply_interval_secs,
		DEFAULT_MENTION_REPLY_INTERVAL_SECS
	);
	let zero = load_text(&replace_line("mention_reply_interval_secs", 0)).unwrap();
	assert_eq!(zero.gateway.mention_reply_interval_secs, 0);
}

/// 解決の待ち行列の上限と返事を待つ上限は、省略すると既定値になり、範囲の外を断ること。
#[test]
fn queue_limits_default_and_range() {
	let omitted = example_text()
		.lines()
		.filter(|line| {
			!line.starts_with("interactive_queue_limit = ")
				&& !line.starts_with("queue_wait_timeout_secs = ")
		})
		.collect::<Vec<_>>()
		.join("\n");
	let config = load_text(&omitted).unwrap();
	assert_eq!(
		config.worker.interactive_queue_limit,
		DEFAULT_INTERACTIVE_QUEUE_LIMIT
	);
	assert_eq!(
		config.worker.queue_wait_timeout_secs,
		DEFAULT_QUEUE_WAIT_TIMEOUT_SECS
	);
	for value in [0, MAX_INTERACTIVE_QUEUE_LIMIT + 1] {
		assert!(
			load_text(&replace_line("interactive_queue_limit", value)).is_err(),
			"{value}"
		);
	}
	// resolve_timeout_secs (見本は 30) より短い上限は断る
	assert!(load_text(&replace_line("queue_wait_timeout_secs", 29)).is_err());
	assert!(load_text(&replace_line("queue_wait_timeout_secs", 30)).is_ok());
}

/// 優先度クラスは見本の値で読め、省略すると Bot は HIGH、ワーカーは ABOVE_NORMAL になること。
/// REALTIME と NORMAL より下は断ること。
#[test]
fn priority_class_defaults_and_values() {
	let config = load_text(&example_text()).unwrap();
	assert_eq!(config.bot.priority_class, ProcessPriority::High);
	assert_eq!(config.worker.priority_class, ProcessPriority::AboveNormal);

	let omitted = example_text()
		.lines()
		.filter(|line| !line.starts_with("priority_class = "))
		.collect::<Vec<_>>()
		.join("\n");
	let config = load_text(&omitted).unwrap();
	assert_eq!(config.bot.priority_class, DEFAULT_BOT_PRIORITY);
	assert_eq!(config.worker.priority_class, DEFAULT_WORKER_PRIORITY);
	assert_eq!(DEFAULT_BOT_PRIORITY, ProcessPriority::High);
	assert_eq!(DEFAULT_WORKER_PRIORITY, ProcessPriority::AboveNormal);

	let normal = load_text(&replace_priority("\"normal\"")).unwrap();
	assert_eq!(normal.bot.priority_class, ProcessPriority::Normal);
	assert_eq!(normal.worker.priority_class, ProcessPriority::Normal);
	for text in ["\"realtime\"", "\"below_normal\"", "\"idle\"", "\"High\""] {
		assert!(
			matches!(
				load_text(&replace_priority(text)),
				Err(ConfigError::Parse { .. })
			),
			"{text}"
		);
	}
}

#[test]
fn activity_type_accepts_known_kinds_and_rejects_others() {
	for (text, expected) in [
		("\"playing\"", ActivityKind::Playing),
		("\"listening\"", ActivityKind::Listening),
		("\"watching\"", ActivityKind::Watching),
		("\"competing\"", ActivityKind::Competing),
	] {
		let config = load_text(&replace_line("activity_type", text)).unwrap();
		assert_eq!(config.bot.activity_type, expected, "{text}");
	}
	for text in ["\"streaming\"", "\"custom\"", "\"Listening\"", "2"] {
		assert!(
			matches!(
				load_text(&replace_line("activity_type", text)),
				Err(ConfigError::Parse { .. })
			),
			"{text}"
		);
	}
}

#[test]
fn lang_accepts_en_and_rejects_unknown() {
	let config = load_text(&replace_line("lang", "\"en\"")).unwrap();
	assert_eq!(config.defaults.lang, Lang::En);
	assert!(matches!(
		load_text(&replace_line("lang", "\"fr\"")),
		Err(ConfigError::Parse { .. })
	));
}

/// Discord は本文の先頭の空白を落とすため、空白で始まる接頭辞ではコマンドが 1 つも届かない。
#[test]
fn prefix_must_not_start_with_whitespace() {
	for bad in ["\"\"", "\" \"", "\" !\"", "\"\\t!\"", "\"\u{3000}!\""] {
		assert_eq!(
			invalid_key(&replace_line("prefix", bad)).as_deref(),
			Some("bot.prefix"),
			"{bad}"
		);
	}
	for good in ["\"!\"", "\"d?\"", "\"bot \""] {
		assert_eq!(invalid_key(&replace_line("prefix", good)), None, "{good}");
	}
}

#[test]
fn empty_activity_name_is_rejected() {
	match load_text(&replace_line("activity_name", "\"\"")) {
		Err(ConfigError::Invalid { key, .. }) => assert_eq!(key, "bot.activity_name"),
		other => panic!("unexpected: {other:?}"),
	}
}

/// 例の設定から、`[節]` の節ごと (次の節の手前まで) と、`key = ` で始まる行を取り除いた文字列を返す。
///
/// # 例
/// `let text = without_section_and_keys("[direct]", &["message_url"]);`
fn without_section_and_keys(section: &str, keys: &[&str]) -> String {
	let mut in_section = false;
	let mut out = String::new();
	for line in example_text().lines() {
		if line.starts_with('[') {
			in_section = line.trim() == section;
		}
		let is_key = keys.iter().any(|k| line.starts_with(&format!("{k} = ")));
		if !in_section && !is_key {
			out.push_str(line);
			out.push('\n');
		}
	}
	out
}

/// 例の設定の `[節]` の中に、`key = value` の行を足した文字列を返す (その節が無ければ末尾に作る)。
fn with_key_in_section(section: &str, key: &str, value: &str) -> String {
	let example = example_text();
	let prefix = format!("{key} = ");
	let mut out = String::new();
	let mut found = false;
	for line in example.lines() {
		if line.starts_with(&prefix) {
			continue;
		}
		out.push_str(line);
		out.push('\n');
		if line.trim() == section {
			out.push_str(&format!("{key} = {value}\n"));
			found = true;
		}
	}
	if !found {
		out.push_str(&format!("\n{section}\n{key} = {value}\n"));
	}
	out
}

#[test]
fn direct_section_and_message_url_have_defaults_when_omitted() {
	// 前の版の config.toml ([direct] と ui.message_url が無い) も読める
	let config = load_text(&without_section_and_keys("[direct]", &["message_url"])).unwrap();
	assert!(config.direct.enabled);
	assert_eq!(config.direct.max_redirects, 5);
	assert_eq!(config.direct.probe_timeout_secs, 10);
	assert_eq!(config.direct.discord_fetch_timeout_secs, 5);
	assert_eq!(
		config.ui.message_url,
		"https://discord.com/channels/{guild}/{channel}/{message}"
	);
}

#[test]
fn direct_section_can_be_partial() {
	// 節の中の一部の項目だけを書いても、残りは既定値になる
	let text = without_section_and_keys("[direct]", &[])
		+ "
[direct]
enabled = false
";
	let config = load_text(&text).unwrap();
	assert!(!config.direct.enabled);
	assert_eq!(config.direct.max_redirects, 5);
}

#[test]
fn message_url_needs_all_placeholders() {
	for bad in [
		"https://discord.com/channels/{guild}/{channel}",
		"https://discord.com/channels/{guild}/{message}",
		"https://discord.com/channels/{channel}/{message}",
	] {
		let text = replace_line("message_url", format!("\"{bad}\""));
		assert_eq!(
			invalid_key(&text).as_deref(),
			Some("ui.message_url"),
			"{bad}"
		);
	}
}

#[test]
fn direct_timeouts_and_redirects_are_bounded() {
	let zero = with_key_in_section("[direct]", "probe_timeout_secs", "0");
	assert_eq!(
		invalid_key(&zero).as_deref(),
		Some("direct.probe_timeout_secs")
	);
	let zero = with_key_in_section("[direct]", "discord_fetch_timeout_secs", "0");
	assert_eq!(
		invalid_key(&zero).as_deref(),
		Some("direct.discord_fetch_timeout_secs")
	);
	let many = with_key_in_section("[direct]", "max_redirects", "21");
	assert_eq!(invalid_key(&many).as_deref(), Some("direct.max_redirects"));
	let max = with_key_in_section("[direct]", "max_redirects", "20");
	assert_eq!(invalid_key(&max), None);
	let none = with_key_in_section("[direct]", "max_redirects", "0");
	assert_eq!(invalid_key(&none), None);
}

#[test]
fn soundcloud_config_defaults_and_bounds() {
	// 節ごと省略しても既定値で読める
	let config = load_text(&without_section_and_keys("[soundcloud]", &[])).unwrap();
	assert!(config.soundcloud.enabled);
	assert_eq!(
		config.soundcloud.segment_hosts,
		vec!["playback.media-streaming.soundcloud.cloud".to_owned()]
	);
	assert_eq!(
		(
			config.soundcloud.header_bytes,
			config.soundcloud.index_concurrency,
			config.soundcloud.max_segments
		),
		(4096, 16, 2000)
	);
	assert_eq!(
		(
			config.soundcloud.index_timeout_secs,
			config.soundcloud.short_link_timeout_secs
		),
		(15, 5)
	);
	// 例の設定の値も既定値と同じ
	let example = load_text(&example_text()).unwrap();
	assert_eq!(example.soundcloud.max_segments, 2000);
	for (key, bad) in [
		("header_bytes", "512"),
		("header_bytes", "70000"),
		("index_concurrency", "0"),
		("index_concurrency", "65"),
		("max_segments", "0"),
		("max_segments", "10001"),
		("index_timeout_secs", "0"),
		("short_link_timeout_secs", "0"),
		("segment_hosts", "[\"https://example.com\"]"),
		("segment_hosts", "[\"\"]"),
		("segment_hosts", "[\".\"]"),
		("segment_hosts", "[\"..\"]"),
		("segment_hosts", "[\"-\"]"),
		("segment_hosts", "[\"-a.example.com\"]"),
		("segment_hosts", "[\"a-.example.com\"]"),
		("segment_hosts", "[\"A.com\"]"),
		("segment_hosts", "[\".example.com\"]"),
		("segment_hosts", "[\"example.com.\"]"),
		("segment_hosts", "[\"a..com\"]"),
		("segment_hosts", "[]"),
	] {
		assert!(
			load_text(&with_key_in_section("[soundcloud]", key, bad)).is_err(),
			"{key} = {bad}"
		);
	}
	for (key, ok) in [
		("header_bytes", "1024"),
		("header_bytes", "65536"),
		("index_concurrency", "64"),
		("max_segments", "10000"),
		("segment_hosts", "[\"a-1.example.com\", \"127.0.0.1\"]"),
	] {
		assert!(
			load_text(&with_key_in_section("[soundcloud]", key, ok)).is_ok(),
			"{key} = {ok}"
		);
	}
}

#[test]
fn soundcloud_section_rejects_unknown_keys() {
	assert!(load_text(&with_key_in_section("[soundcloud]", "bogus", "1")).is_err());
}

#[test]
fn niconico_config_defaults() {
	// 節ごと省略しても既定値で読める
	let config = load_text(&without_section_and_keys("[niconico]", &[])).unwrap();
	assert!(config.niconico.enabled);
	assert_eq!(
		config.niconico.segment_hosts,
		vec![
			"delivery.domand.nicovideo.jp".to_owned(),
			"asset.domand.nicovideo.jp".to_owned()
		]
	);
	assert_eq!(
		(
			config.niconico.header_bytes,
			config.niconico.index_concurrency,
			config.niconico.index_timeout_secs,
			config.niconico.max_segments
		),
		(4096, 16, 15, 2000)
	);
	// 例の設定の値も既定値と同じ
	let example = load_text(&example_text()).unwrap();
	assert!(example.niconico.enabled);
	assert_eq!(
		example.niconico.segment_hosts,
		config.niconico.segment_hosts
	);
	assert_eq!(example.niconico.max_segments, 2000);
}

#[test]
fn niconico_config_bounds() {
	for (key, bad) in [
		("header_bytes", "1023"),
		("header_bytes", "65537"),
		("index_concurrency", "0"),
		("index_concurrency", "65"),
		("max_segments", "0"),
		("max_segments", "10001"),
		("index_timeout_secs", "0"),
		("segment_hosts", "[]"),
		("segment_hosts", "[\"A.com\"]"),
		("segment_hosts", "[\"https://example.com\"]"),
	] {
		assert!(
			load_text(&with_key_in_section("[niconico]", key, bad)).is_err(),
			"{key} = {bad}"
		);
	}
	for (key, ok) in [
		("header_bytes", "1024"),
		("header_bytes", "65536"),
		("index_concurrency", "64"),
		("max_segments", "10000"),
	] {
		assert!(
			load_text(&with_key_in_section("[niconico]", key, ok)).is_ok(),
			"{key} = {ok}"
		);
	}
	assert!(load_text(&with_key_in_section("[niconico]", "bogus", "1")).is_err());
}

#[test]
fn hls_source_config_is_built_from_either_section() {
	let config = load_text(&example_text()).unwrap();
	let sc = HlsSourceConfig::from(&config.soundcloud);
	assert_eq!(sc.segment_hosts, config.soundcloud.segment_hosts);
	assert_eq!(
		(
			sc.header_bytes,
			sc.index_concurrency,
			sc.index_timeout_secs,
			sc.max_segments
		),
		(4096, 16, 15, 2000)
	);
	let nc = HlsSourceConfig::from(&config.niconico);
	assert_eq!(nc.segment_hosts, config.niconico.segment_hosts);
	assert_eq!(
		(
			nc.header_bytes,
			nc.index_concurrency,
			nc.index_timeout_secs,
			nc.max_segments
		),
		(4096, 16, 15, 2000)
	);
}

/// TOML の値を `節.キー.項目` の形の葉の表へ平らにする。
///
/// - 入れ子の表は `.` で、配列は `[番号]` でつなぐ
/// - 文字列でない葉は、TOML の表記の文字列にして入れる
///
/// # 引数
/// - `prefix`: ここまでのキーの道筋
/// - `value`: 平らにする値
/// - `out`: 葉の道筋と値の表 (結果をここへ足す)
///
/// # 例
/// `flatten_toml("", &toml::Value::Table(root), &mut leaves);`
fn flatten_toml(prefix: &str, value: &toml::Value, out: &mut BTreeMap<String, String>) {
	match value {
		toml::Value::Table(table) => {
			for (key, inner) in table {
				let path = if prefix.is_empty() {
					key.clone()
				} else {
					format!("{prefix}.{key}")
				};
				flatten_toml(&path, inner, out);
			}
		}
		toml::Value::Array(items) => {
			for (index, inner) in items.iter().enumerate() {
				flatten_toml(&format!("{prefix}[{index}]"), inner, out);
			}
		}
		toml::Value::String(text) => {
			out.insert(prefix.to_owned(), text.clone());
		}
		other => {
			out.insert(prefix.to_owned(), other.to_string());
		}
	}
}

/// 文面のファイルを読み、平らにした葉の表を返す。
///
/// # 引数
/// - `lang_code`: `ja` か `en`
///
/// # 戻り値
/// `節.キー.項目` から文字列への表 (並びはキー順)
///
/// # 例
/// `let ja = flat_messages("ja");`
fn flat_messages(lang_code: &str) -> BTreeMap<String, String> {
	let text = std::fs::read_to_string(root(&format!("messages/{lang_code}.toml"))).unwrap();
	let table: toml::Table = toml::from_str(&text).unwrap();
	let mut out = BTreeMap::new();
	flatten_toml("", &toml::Value::Table(table), &mut out);
	out
}

/// 文字列から `{name}` (name は小文字と `_`) の名前の集合を取る。
///
/// # 引数
/// - `text`: 差し込みを含む文面
///
/// # 戻り値
/// 名前の集合 (重複は 1 つにまとまる)
///
/// # 例
/// `assert_eq!(placeholders("{a}{b}{a}").len(), 2);`
fn placeholders(text: &str) -> BTreeSet<String> {
	let mut names = BTreeSet::new();
	let mut rest = text;
	while let Some(start) = rest.find('{') {
		let after = &rest[start + 1..];
		match after.find('}') {
			Some(end) => {
				let name = &after[..end];
				if !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') {
					names.insert(name.to_owned());
				}
				rest = &after[end + 1..];
			}
			None => break,
		}
	}
	names
}

#[test]
fn messages_have_same_keys_in_both_languages() {
	let ja: BTreeSet<String> = flat_messages("ja").into_keys().collect();
	let en: BTreeSet<String> = flat_messages("en").into_keys().collect();
	let only_ja: Vec<_> = ja.difference(&en).collect();
	let only_en: Vec<_> = en.difference(&ja).collect();
	assert!(
		only_ja.is_empty() && only_en.is_empty(),
		"ja にだけある: {only_ja:?} / en にだけある: {only_en:?}"
	);
}

/// `?p` の説明と断りの文面が、再生できる音源をすべて挙げていて、Embed の項目に収まること。
#[test]
fn messages_name_every_playable_source() {
	for (lang, niconico, audio_file) in [
		("ja", "ニコニコ動画", "音声ファイル"),
		("en", "Niconico", "audio file"),
	] {
		let texts = flat_messages(lang);
		for key in [
			"help.page_1[1].value",
			"help.usage_p",
			"error.unsupported_url.text",
		] {
			let text = &texts[key];
			for source in ["YouTube", "SoundCloud", niconico, "Bandcamp", audio_file] {
				// 使い方は、例の URL で YouTube を示している
				let shown = text.contains(source)
					|| (source == "YouTube" && text.contains("https://www.youtube.com/"));
				assert!(shown, "{lang} の {key} に {source} が無い");
			}
			assert!(
				text.chars().count() <= FIELD_VALUE_LIMIT,
				"{lang} の {key} が長い"
			);
		}
	}
}

#[test]
fn messages_have_same_placeholders_per_key() {
	let ja = flat_messages("ja");
	let en = flat_messages("en");
	let mut mismatches = Vec::new();
	for (key, ja_text) in &ja {
		let Some(en_text) = en.get(key) else {
			continue;
		};
		let (ja_names, en_names) = (placeholders(ja_text), placeholders(en_text));
		if ja_names != en_names {
			mismatches.push(format!("{key}: ja={ja_names:?} en={en_names:?}"));
		}
	}
	assert!(
		mismatches.is_empty(),
		"差し込みの名前が合わない:\n{}",
		mismatches.join("\n")
	);
}

/// Rust のソースから、文字列リテラルの中身を取り出す。
///
/// - 行コメントとブロックコメントは読み飛ばす (コメント中の引用符で数えが狂わない)
/// - 通常の文字列は `\` の次の 1 文字を飛ばす。raw 文字列は `r#"` から対応する `"#` まで
/// - 文字リテラル (引用符 1 文字のものなど) は文字列として数えない。ライフタイムは無視する
///
/// # 引数
/// - `source`: .rs の本文
///
/// # 戻り値
/// 文字列リテラルの中身 (エスケープは解かず、そのまま)
///
/// # 例
/// `assert_eq!(string_literals("let a = \"x.y\";"), vec!["x.y"]);`
fn string_literals(source: &str) -> Vec<String> {
	let chars: Vec<char> = source.chars().collect();
	let mut out = Vec::new();
	let mut i = 0;
	while i < chars.len() {
		match chars[i] {
			'/' if chars.get(i + 1) == Some(&'/') => {
				while i < chars.len() && chars[i] != '\n' {
					i += 1;
				}
			}
			'/' if chars.get(i + 1) == Some(&'*') => {
				let mut depth = 1;
				i += 2;
				while i < chars.len() && depth > 0 {
					if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
						depth += 1;
						i += 2;
					} else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
						depth -= 1;
						i += 2;
					} else {
						i += 1;
					}
				}
			}
			'\'' => {
				// 文字リテラルなら閉じの引用符まで飛ばす。ライフタイムなら 1 文字だけ進める
				if chars.get(i + 1) == Some(&'\\') && chars.get(i + 3) == Some(&'\'') {
					i += 4;
				} else if chars.get(i + 2) == Some(&'\'') {
					i += 3;
				} else {
					i += 1;
				}
			}
			'r' if matches!(chars.get(i + 1), Some('"' | '#'))
				&& (i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_')) =>
			{
				let mut j = i + 1;
				let mut hashes = 0;
				while chars.get(j) == Some(&'#') {
					hashes += 1;
					j += 1;
				}
				if chars.get(j) != Some(&'"') {
					i += 1;
					continue;
				}
				j += 1;
				let start = j;
				let closing: Vec<char> = std::iter::once('"')
					.chain(std::iter::repeat_n('#', hashes))
					.collect();
				while j < chars.len() && chars[j..].len() >= closing.len() {
					if chars[j..j + closing.len()] == closing[..] {
						break;
					}
					j += 1;
				}
				out.push(chars[start..j.min(chars.len())].iter().collect());
				i = j + closing.len();
			}
			'"' => {
				let mut j = i + 1;
				let mut text = String::new();
				while j < chars.len() && chars[j] != '"' {
					if chars[j] == '\\' {
						text.push(chars[j]);
						j += 1;
					}
					if let Some(c) = chars.get(j) {
						text.push(*c);
					}
					j += 1;
				}
				out.push(text);
				i = j + 1;
			}
			_ => i += 1,
		}
	}
	out
}

/// ディレクトリの下の `.rs` を再帰して集める。
///
/// # 引数
/// - `dir`: 探す起点
/// - `out`: 見つけたファイルのパス (結果をここへ足す)
///
/// # 例
/// `collect_rs_files(&root("src"), &mut files);`
fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
	for entry in std::fs::read_dir(dir).unwrap() {
		let path = entry.unwrap().path();
		if path.is_dir() {
			collect_rs_files(&path, out);
		} else if path.extension().is_some_and(|ext| ext == "rs") {
			out.push(path);
		}
	}
}

#[test]
fn code_message_keys_are_validated() {
	// 節の名前は ja.toml の最上位の表から作る
	let text = std::fs::read_to_string(root("messages/ja.toml")).unwrap();
	let table: toml::Table = toml::from_str(&text).unwrap();
	let sections: Vec<&str> = table.keys().map(String::as_str).collect();
	let registered: BTreeSet<&str> = NOTICE_KEYS
		.iter()
		.chain(TEXT_KEYS)
		.chain(FIELD_KEYS)
		.copied()
		.collect();

	let mut files = Vec::new();
	collect_rs_files(&root("src"), &mut files);
	assert!(!files.is_empty());
	let mut unknown = Vec::new();
	let mut scanned = 0;
	for file in &files {
		// config.rs と、管理画面の設定の項目の表 (schema.rs) の `ui.xxx` は config.toml の [ui] の項目名で、文面のキーではない
		if file
			.file_name()
			.is_some_and(|name| name == "config.rs" || name == "schema.rs")
		{
			continue;
		}
		let source = std::fs::read_to_string(file).unwrap();
		for literal in string_literals(&source) {
			let Some((section, key)) = literal.split_once('.') else {
				continue;
			};
			let key_shape = !key.is_empty()
				&& key.bytes().all(|b| {
					b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.'
				});
			if !sections.contains(&section) || !key_shape {
				continue;
			}
			scanned += 1;
			if !registered.contains(literal.as_str()) {
				unknown.push(format!("{}: \"{literal}\"", file.display()));
			}
		}
	}
	assert!(
		scanned > 0,
		"キーの形の文字列が 1 つも見つからない (走査が壊れている)"
	);
	assert!(
		unknown.is_empty(),
		"一覧にないキー:\n{}",
		unknown.join("\n")
	);
}

/// `[web]` を差し替えた見本を読む。
fn with_web(web: &str) -> Result<Config, toml::de::Error> {
	let text = std::fs::read_to_string(root("config.example.toml")).unwrap();
	let start = text.find("[web]").unwrap();
	toml::from_str(&format!("{}{web}", &text[..start]))
}

#[test]
fn web_section_is_optional_and_unchecked_while_disabled() {
	assert!(!with_web("").unwrap().web.enabled);
	let config = with_web("[web]\nlisten = \"0.0.0.0:1\"\nallow = [\"0.0.0.0/0\"]").unwrap();
	assert!(config.validate().is_ok());
	assert!(with_web("[web]\nport = 1").is_err(), "知らない項目");
}

#[test]
fn enabled_web_accepts_only_local_addresses() {
	let check = |listen: &str, allow: &str, hostname: &str| {
		let web = format!(
			"[web]\nenabled = true\nlisten = \"{listen}\"\nallow = [{allow}]\nhostname = \"{hostname}\""
		);
		match with_web(&web).unwrap().validate() {
			Ok(()) => None,
			Err(ConfigError::Invalid { key, .. }) => Some(key),
			Err(other) => panic!("{other}"),
		}
	};
	let lan = "\"192.168.0.0/24\"";
	assert_eq!(check("192.168.0.10:8443", lan, "bot"), None);
	assert_eq!(check("127.0.0.1:8443", "\"127.0.0.1\"", ""), None);
	for listen in [
		"",
		"0.0.0.0:8443",
		"8.8.8.8:8443",
		"[::1]:8443",
		"192.168.0.10",
		"192.168.0.10:0",
		"bot:8443",
	] {
		assert_eq!(
			check(listen, lan, "").as_deref(),
			Some("web.listen"),
			"{listen}"
		);
	}
	for allow in [
		"",
		"\"0.0.0.0/0\"",
		"\"192.168.0.0/24\", \"8.8.8.8\"",
		"\"lan\"",
	] {
		let key = check("192.168.0.10:8443", allow, "");
		assert_eq!(key.as_deref(), Some("web.allow"), "{allow}");
	}
	let key = check("192.168.0.10:8443", lan, "Bot PC");
	assert_eq!(key.as_deref(), Some("web.hostname"));
}

/// 検査の順に並べた、節・項目・範囲の外の値。
const INVALID_IN_ORDER: &[(&str, &str, &str)] = &[
	("bot", "prefix", "\"\""),
	("bot", "activity_name", "\" \""),
	("bot", "log_level", "\"x\""),
	("defaults", "volume", "2.0"),
	("defaults", "queue_limit", "0"),
	("defaults", "playlist_limit", "0"),
	("defaults", "alone_timeout_secs", "601"),
	("limits", "actor_mailbox", "0"),
	("worker", "worker_count", "0"),
	("worker", "prefetch_reserved_workers", "9"),
	("worker", "resolve_timeout_secs", "0"),
	("worker", "startup_timeout_secs", "0"),
	("worker", "ping_interval_secs", "0"),
	("worker", "ping_timeout_secs", "0"),
	("worker", "interactive_queue_limit", "0"),
	("worker", "queue_wait_timeout_secs", "0"),
	("worker", "rate_limit_backoff_secs", "0"),
	("worker", "rate_limit_backoff_max_secs", "0"),
	("worker", "youtube_premium", "\"x\""),
	("update", "time", "\"x\""),
	("paths", "uv", "\"\""),
	("paths", "worker_envs", "\".\""),
	("update", "packages", "\"\""),
	("update", "python", "\"\""),
	("update", "check_video", "\"\""),
	("update", "install_timeout_secs", "0"),
	("update", "check_timeout_secs", "0"),
	("playback", "chunk_size_bytes", "0"),
	("playback", "initial_chunk_size_bytes", "0"),
	("playback", "chunk_fetch_timeout_secs", "0"),
	("playback", "chunk_fetch_attempts", "0"),
	("playback", "url_refresh_margin_secs", "604801"),
	("playback", "available_wait_max_secs", "604801"),
	("playback", "slow_notice_secs", "604801"),
	("playback", "position_save_interval_secs", "0"),
	("playback", "pipe_format", "\"\""),
	("playback", "skip_streak_limit", "0"),
	("playback", "skip_streak_reset_secs", "0"),
	("playback", "linger_secs", "604801"),
	("health", "check_interval_secs", "0"),
	("health", "dave_grace_secs", "604801"),
	("health", "unhealthy_checks", "0"),
	("health", "auto_rejoin_window_secs", "0"),
	("voice", "call_timeout_secs", "0"),
	("voice", "join_timeout_secs", "0"),
	("voice", "access_check_timeout_secs", "0"),
	("voice", "leave_confirm_timeout_ms", "10001"),
	("limits", "actor_idle_timeout_secs", "1"),
	("cache", "track_days", "0"),
	("db", "batch_size", "0"),
	("db", "read_connections", "0"),
	("db", "writer_queue", "0"),
	("shutdown", "timeout_secs", "0"),
	("restore", "stagger_ms", "5001"),
	("ui", "thumbnail_url", "\"\""),
	("ui", "watch_url", "\"\""),
	("ui", "pagination_timeout_secs", "0"),
	("ui", "message_url", "\"\""),
	("ui", "image_recheck_secs", "61"),
	("direct", "probe_timeout_secs", "0"),
	("direct", "discord_fetch_timeout_secs", "0"),
	("direct", "max_redirects", "21"),
	("soundcloud", "index_timeout_secs", "0"),
	("soundcloud", "short_link_timeout_secs", "0"),
	("soundcloud", "header_bytes", "0"),
	("soundcloud", "index_concurrency", "0"),
	("soundcloud", "max_segments", "0"),
	("soundcloud", "segment_hosts", "[]"),
	("niconico", "index_timeout_secs", "0"),
	("niconico", "header_bytes", "0"),
	("niconico", "index_concurrency", "0"),
	("niconico", "max_segments", "0"),
	("niconico", "segment_hosts", "[]"),
	("gateway", "ready_wait_secs", "0"),
	("gateway", "mention_reply_interval_secs", "604801"),
	("gateway", "event_send_timeout_secs", "0"),
];

/// すべての項目が誤っているとき、決まった順で最初の誤りを返すこと (先頭から 1 つずつ直して確かめる)。
#[test]
fn first_invalid_key_follows_a_fixed_order() {
	let mut root: toml::Table = toml::from_str(&example_text()).unwrap();
	let valid = root.clone();
	let bad = |value: &str| {
		let parsed: toml::Table = toml::from_str(&format!("v = {value}")).unwrap();
		parsed["v"].clone()
	};
	for (section, key, value) in INVALID_IN_ORDER {
		root[*section][*key] = bad(value);
	}
	// 管理画面は、有効なのに待ち受けのアドレスが無い形にする
	root["web"]["enabled"] = toml::Value::Boolean(true);
	for (section, key, _) in INVALID_IN_ORDER {
		let text = toml::to_string(&root).unwrap();
		assert_eq!(invalid_key(&text), Some(format!("{section}.{key}")));
		root[*section][*key] = valid[*section][*key].clone();
	}
	let text = toml::to_string(&root).unwrap();
	assert_eq!(invalid_key(&text).as_deref(), Some("web.listen"));
	root["web"] = valid["web"].clone();
	assert_eq!(invalid_key(&toml::to_string(&root).unwrap()), None);
}

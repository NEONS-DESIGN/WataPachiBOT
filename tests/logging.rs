//! ログの初期化の試験。日付ごとのファイルへ書かれ、ANSI の色コードが混ざらないことを確かめる。
//! コンソールの出力先が止まっても、ログを出す側が待たないことも確かめる。
//! 水準の指定 (`RUST_LOG` が無いときの依存クレートの水準、不正な `RUST_LOG` の扱い) も確かめる。
//! 現地時刻の日付でファイルを替えること、古いファイルを保持数まで消すことも確かめる。

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};

use time::format_description::well_known::Rfc3339;
use time::macros::datetime;
use time::{OffsetDateTime, UtcOffset};
use tracing::Level;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Registry};
use watapachi_bot::config::{ActivityKind, BotConfig, ProcessPriority};
use watapachi_bot::logging::{
	build, build_with_console, choose_filter, ensure_logs_dir, LocalDailyFile, LoggingError,
};

/// 試験用の BotConfig を作る。
fn bot_config(level: &str) -> BotConfig {
	BotConfig {
		prefix: "?".to_string(),
		log_level: level.to_string(),
		log_retention_days: 30,
		activity_name: "{prefix}help".to_string(),
		activity_type: ActivityKind::Listening,
		priority_class: ProcessPriority::Normal,
	}
}

/// ログのディレクトリにあるファイルがちょうど 1 つであることを確かめ、その内容を返す。
fn read_single_log(dir: &Path) -> String {
	let files: Vec<_> = std::fs::read_dir(dir)
		.unwrap()
		.map(|entry| entry.unwrap().path())
		.collect();
	assert_eq!(files.len(), 1, "log files: {files:?}");
	let name = files[0].file_name().unwrap().to_string_lossy().into_owned();
	assert!(name.starts_with("watapachi-bot."), "name: {name}");
	assert!(name.ends_with(".log"), "name: {name}");
	std::fs::read_to_string(&files[0]).unwrap()
}

#[test]
fn log_file_is_written() {
	let dir = tempfile::tempdir().unwrap();
	let (subscriber, guard) = build(&bot_config("info"), dir.path()).unwrap();
	tracing::subscriber::with_default(subscriber, || tracing::info!("hello-log-test"));
	drop(guard);
	let text = read_single_log(dir.path());
	assert!(text.contains("hello-log-test"));
	assert!(!text.contains('\u{1b}'), "ANSI escape in file: {text:?}");
}

/// 差し替えた時刻で書き手を作る。返した `Arc` を書き換えると時刻が進む。
fn clocked(
	dir: &Path,
	start: OffsetDateTime,
	max: Option<usize>,
) -> (LocalDailyFile, Arc<Mutex<OffsetDateTime>>) {
	let now = Arc::new(Mutex::new(start));
	let read = Arc::clone(&now);
	let file = LocalDailyFile::with_clock(
		dir,
		"watapachi-bot",
		"log",
		max,
		Box::new(move || *read.lock().unwrap()),
	)
	.unwrap();
	(file, now)
}

/// ディレクトリのファイル名を並べて返す。
fn file_names(dir: &Path) -> Vec<String> {
	let mut names: Vec<String> = std::fs::read_dir(dir)
		.unwrap()
		.map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
		.collect();
	names.sort();
	names
}

/// 日付は現地時刻で決め、現地時刻の 0 時を過ぎた最初の書き込みで次の日のファイルへ替えること。
#[test]
fn local_daily_file_rolls_at_local_midnight() {
	let dir = tempfile::tempdir().unwrap();
	// UTC では 12-02 の 14:59:59。現地時刻 (+09:00) の日付でファイルを決める
	let (mut file, now) = clocked(dir.path(), datetime!(2026-12-02 23:59:59 +09:00), None);
	writeln!(file, "before").unwrap();
	assert!(file
		.current_path()
		.ends_with("watapachi-bot.2026-12-02.log"));
	*now.lock().unwrap() = datetime!(2026-12-03 00:00:00 +09:00);
	writeln!(file, "after").unwrap();
	file.flush().unwrap();
	assert!(file
		.current_path()
		.ends_with("watapachi-bot.2026-12-03.log"));

	let read = |name: &str| std::fs::read_to_string(dir.path().join(name)).unwrap();
	assert_eq!(read("watapachi-bot.2026-12-02.log"), "before\n");
	assert_eq!(read("watapachi-bot.2026-12-03.log"), "after\n");
}

/// 同じ形の名前のファイルを日付の新しい順に保持数まで残し、ほかの名前のファイルには触れないこと。
#[test]
fn local_daily_file_prunes_old_files() {
	let dir = tempfile::tempdir().unwrap();
	for day in 1..=4 {
		let name = format!("watapachi-bot.2026-11-{day:02}.log");
		std::fs::write(dir.path().join(name), "old").unwrap();
	}
	std::fs::write(dir.path().join("stop-before-reboot.log"), "keep").unwrap();
	std::fs::write(dir.path().join("watapachi-bot.log"), "keep").unwrap();

	let (mut file, now) = clocked(dir.path(), datetime!(2026-11-05 12:00:00 +09:00), Some(3));
	assert_eq!(
		file_names(dir.path()),
		vec![
			"stop-before-reboot.log",
			"watapachi-bot.2026-11-03.log",
			"watapachi-bot.2026-11-04.log",
			"watapachi-bot.2026-11-05.log",
			"watapachi-bot.log",
		]
	);

	// 替えたときにも消す
	*now.lock().unwrap() = datetime!(2026-11-06 00:00:01 +09:00);
	writeln!(file, "next").unwrap();
	assert_eq!(
		file_names(dir.path()),
		vec![
			"stop-before-reboot.log",
			"watapachi-bot.2026-11-04.log",
			"watapachi-bot.2026-11-05.log",
			"watapachi-bot.2026-11-06.log",
			"watapachi-bot.log",
		]
	);
}

/// 各行の時刻は、ずれ付きの現地時刻 (RFC 3339) で出ること。
#[test]
fn log_line_time_has_local_offset() {
	let dir = tempfile::tempdir().unwrap();
	let (subscriber, guard) = build(&bot_config("info"), dir.path()).unwrap();
	tracing::subscriber::with_default(subscriber, || tracing::info!("offset-test"));
	drop(guard);
	let text = read_single_log(dir.path());
	let stamp = text.split_whitespace().next().unwrap();
	let parsed = OffsetDateTime::parse(stamp, &Rfc3339)
		.unwrap_or_else(|error| panic!("stamp: {stamp}: {error}"));
	let local = UtcOffset::current_local_offset().unwrap_or(UtcOffset::UTC);
	assert_eq!(parsed.offset(), local, "stamp: {stamp}");
}

/// 開くまで書き込みを止めるコンソールの出力先 (簡易編集モードで選択中の標準エラーの代わり)。
struct StalledConsole {
	gate: std::sync::mpsc::Receiver<()>,
	opened: bool,
	written: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
}

impl std::io::Write for StalledConsole {
	fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
		if !self.opened {
			// 開く合図か、送り手が消えるまで止まる
			let _ = self.gate.recv();
			self.opened = true;
		}
		self.written.lock().unwrap().extend_from_slice(buf);
		Ok(buf.len())
	}

	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

#[test]
fn stalled_console_does_not_block_logging() {
	let dir = tempfile::tempdir().unwrap();
	let (open, gate) = std::sync::mpsc::channel();
	let written = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
	let console = StalledConsole {
		gate,
		opened: false,
		written: std::sync::Arc::clone(&written),
	};
	let (subscriber, guard) = build_with_console(&bot_config("info"), dir.path(), console).unwrap();
	let started = std::time::Instant::now();
	tracing::subscriber::with_default(subscriber, || {
		for i in 0..100 {
			tracing::info!("stalled-console-{i}");
		}
	});
	// コンソールが止まっていても、ログを出す側は待たない
	assert!(
		started.elapsed() < std::time::Duration::from_secs(5),
		"{:?}",
		started.elapsed()
	);
	open.send(()).unwrap();
	drop(guard);
	let text = String::from_utf8_lossy(&written.lock().unwrap()).into_owned();
	assert!(text.contains("stalled-console-99"), "{text}");
	assert!(read_single_log(dir.path()).contains("stalled-console-99"));
}

#[test]
fn build_creates_missing_log_directory() {
	let root = tempfile::tempdir().unwrap();
	let logs = root.path().join("nested").join("logs");
	let (_subscriber, _guard) = build(&bot_config("info"), &logs).unwrap();
	assert!(logs.is_dir());
}

#[test]
fn ensure_logs_dir_reports_io_error_under_a_file() {
	let root = tempfile::tempdir().unwrap();
	let file = root.path().join("f");
	std::fs::write(&file, b"x").unwrap();
	let result = ensure_logs_dir(&file.join("logs"));
	assert!(matches!(result, Err(LoggingError::Io(_))), "{result:?}");
}

#[test]
fn level_filters_lower_events() {
	let dir = tempfile::tempdir().unwrap();
	let (subscriber, guard) = build(&bot_config("warn"), dir.path()).unwrap();
	tracing::subscriber::with_default(subscriber, || {
		tracing::info!("quiet-info");
		tracing::warn!("loud-warn");
	});
	drop(guard);
	let text = read_single_log(dir.path());
	assert!(text.contains("loud-warn"));
	assert!(!text.contains("quiet-info"));
}

/// その指定で依存クレートのイベントが通るか。`songbird_info` が true なら songbird の info、
/// false なら twilight_http の debug を確かめる。
fn passes(filter: EnvFilter, songbird_info: bool) -> bool {
	let subscriber = Registry::default().with(filter);
	tracing::subscriber::with_default(subscriber, || {
		if songbird_info {
			tracing::enabled!(target: "songbird::driver", Level::INFO)
		} else {
			tracing::enabled!(target: "twilight_http::client", Level::DEBUG)
		}
	})
}

#[test]
fn default_filter_quiets_dependencies() {
	let (filter, warning) = choose_filter(None, "debug").unwrap();
	assert!(warning.is_none());
	let text = filter.to_string();
	assert!(text.contains("songbird=warn"), "{text}");
	assert!(text.contains("twilight_http=info"), "{text}");
	assert!(text.contains("twilight_gateway=info"), "{text}");
	// bot.log_level が debug でも、songbird の info と twilight_http の debug は出さない
	assert!(!passes(choose_filter(None, "debug").unwrap().0, true));
	assert!(!passes(choose_filter(None, "debug").unwrap().0, false));
	// 429 の再送の info は、インタラクションのトークンを含む span の中で出るため出さない
	let response = choose_filter(None, "info").unwrap().0;
	let subscriber = Registry::default().with(response);
	tracing::subscriber::with_default(subscriber, || {
		assert!(!tracing::enabled!(target: "twilight_http::response::future", Level::INFO));
		assert!(tracing::enabled!(target: "twilight_http::response::future", Level::WARN));
		assert!(tracing::enabled!(target: "twilight_http::client", Level::INFO));
	});
	// 空の RUST_LOG は無いときと同じ
	let (empty, warning) = choose_filter(Some("  "), "debug").unwrap();
	assert!(warning.is_none());
	assert_eq!(empty.to_string(), text);
}

#[test]
fn rust_log_overrides_or_falls_back_with_warning() {
	// 正しい RUST_LOG はそのまま使う (依存クレートも絞らない)
	let (filter, warning) = choose_filter(Some("trace"), "info").unwrap();
	assert!(warning.is_none());
	assert!(passes(filter, false));

	// 不正な RUST_LOG は捨てずに警告し、bot.log_level に戻る
	let (filter, warning) = choose_filter(Some("songbird=notalevel"), "warn").unwrap();
	let warning = warning.expect("警告がある");
	assert!(warning.contains("RUST_LOG"), "{warning}");
	assert!(warning.contains("warn"), "{warning}");
	assert!(filter.to_string().contains("songbird=warn"));

	// bot.log_level 自体が不正ならエラー
	assert!(choose_filter(None, "nope=[").is_err());
}

//! 現地時刻の日付ごとのログファイルへ追記する書き手。
//! - ファイル名は `{prefix}.YYYY-MM-DD.{suffix}`。日付は現地時刻で、0 時を過ぎた最初の書き込みで次の日のファイルへ替える
//! - 作るときと替えるときに、同じ形の名前のファイルを日付の新しい順に `max_files` 個まで残し、古いものを消す
//!   (書いている途中のファイルは消さない)
//! - 時刻は差し替えられる (試験で日付をまたがせるため)。本番は `local_now` (現地時刻が分からなければ UTC)
//! - 書き込みはログの専用のスレッドから来るため、ここで tracing のログを出さない (出すと自分へ戻る)。
//!   古いファイルを消せなかったときは標準エラーへ書くだけにする
//!
//! 呼び出し方:
//! ```ignore
//! let file = LocalDailyFile::new(dir, "watapachi-bot", "log", Some(30))?;
//! let (writer, guard) = tracing_appender::non_blocking(file);
//! ```

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use time::{Date, Month, OffsetDateTime, Time};

/// 今の時刻を返す関数。現地時刻のずれ (offset) を持った値を返すこと。
pub type Clock = Box<dyn Fn() -> OffsetDateTime + Send>;

/// ファイル名の日付の部分の長さ (`YYYY-MM-DD`)。
const DATE_LEN: usize = 10;

/// 現地時刻の日付ごとのログファイル。`std::io::Write` で追記する。
pub struct LocalDailyFile {
	dir: PathBuf,
	prefix: String,
	suffix: String,
	max_files: Option<usize>,
	clock: Clock,
	/// 次のファイルへ替える時刻 (今のファイルの日付の翌日の 0 時)
	next_rollover: OffsetDateTime,
	/// 今書いているファイルのパス
	path: PathBuf,
	file: File,
}

impl LocalDailyFile {
	/// 現地時刻で日付を決める書き手を作り、今日のファイルを開く (無ければ作る)。
	///
	/// # 引数
	/// - `dir`: ログのディレクトリ (あること)
	/// - `prefix`: ファイル名の前置き
	/// - `suffix`: ファイル名の拡張子 (`.` を含めない)
	/// - `max_files`: 残すファイルの数 (今のファイルを含む)。None なら消さない
	///
	/// # 戻り値
	/// 書き手
	///
	/// # エラー
	/// ファイルを開けなかった場合
	///
	/// # 例
	/// `let file = LocalDailyFile::new(dir, "watapachi-bot", "log", Some(30))?;`
	pub fn new(
		dir: &Path,
		prefix: &str,
		suffix: &str,
		max_files: Option<usize>,
	) -> io::Result<Self> {
		Self::with_clock(dir, prefix, suffix, max_files, Box::new(local_now))
	}

	/// 時刻を差し替えた書き手を作る (試験で日付をまたがせるため)。
	///
	/// # 引数
	/// - `clock`: 今の時刻を返す関数。ほかは `new` と同じ
	///
	/// # 戻り値
	/// 書き手
	///
	/// # エラー
	/// ファイルを開けなかった場合
	///
	/// # 例
	/// `let file = LocalDailyFile::with_clock(dir, "a", "log", Some(3), Box::new(move || *now.lock().unwrap()))?;`
	pub fn with_clock(
		dir: &Path,
		prefix: &str,
		suffix: &str,
		max_files: Option<usize>,
		clock: Clock,
	) -> io::Result<Self> {
		let now = clock();
		let path = dir.join(file_name(prefix, suffix, now.date()));
		let file = open_append(&path)?;
		let this = Self {
			dir: dir.to_path_buf(),
			prefix: prefix.to_owned(),
			suffix: suffix.to_owned(),
			max_files,
			clock,
			next_rollover: next_midnight(now),
			path,
			file,
		};
		this.prune();
		Ok(this)
	}

	/// 今書いているファイルのパスを返す。
	///
	/// # 例
	/// `assert!(file.current_path().ends_with("a.2026-12-03.log"));`
	pub fn current_path(&self) -> &Path {
		&self.path
	}

	/// 日付が替わっていれば、次の日のファイルを開いて替える。
	///
	/// - 開けなければ今のファイルに書き続ける (ログを失わないため)。次の書き込みで開き直す
	///
	/// # 例
	/// `self.roll_if_due();`
	fn roll_if_due(&mut self) {
		let now = (self.clock)();
		if now < self.next_rollover {
			return;
		}
		let path = self
			.dir
			.join(file_name(&self.prefix, &self.suffix, now.date()));
		match open_append(&path) {
			Ok(file) => {
				// 前のファイルの残りは OS が書き出す。失敗しても次のファイルへ進む
				let _ = self.file.flush();
				self.file = file;
				self.path = path;
				self.next_rollover = next_midnight(now);
				self.prune();
			}
			Err(error) => {
				eprintln!(
					"次の日のログファイルを開けません ({}): {error}",
					path.display()
				);
			}
		}
	}

	/// 同じ形の名前のファイルを日付の新しい順に `max_files` 個まで残し、古いものを消す。
	///
	/// - 今書いているファイルは数に含め、消さない
	/// - 消せなかったファイルは標準エラーに書いて残す (次の替えで消し直す)
	///
	/// # 例
	/// `self.prune();`
	fn prune(&self) {
		let Some(max_files) = self.max_files else {
			return;
		};
		let entries = match std::fs::read_dir(&self.dir) {
			Ok(entries) => entries,
			Err(error) => {
				eprintln!(
					"ログのディレクトリを読めません ({}): {error}",
					self.dir.display()
				);
				return;
			}
		};
		let mut dated: Vec<(Date, PathBuf)> = entries
			.filter_map(Result::ok)
			.filter_map(|entry| {
				let name = entry.file_name();
				let date = parse_file_date(name.to_str()?, &self.prefix, &self.suffix)?;
				Some((date, entry.path()))
			})
			.collect();
		dated.sort_by_key(|(date, _)| std::cmp::Reverse(*date));
		for (_, path) in dated.into_iter().skip(max_files) {
			if path == self.path {
				continue;
			}
			if let Err(error) = std::fs::remove_file(&path) {
				eprintln!("古いログファイルを消せません ({}): {error}", path.display());
			}
		}
	}
}

impl Write for LocalDailyFile {
	/// 日付が替わっていれば次のファイルへ替えてから、今のファイルへ追記する。
	fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
		self.roll_if_due();
		self.file.write(buf)
	}

	/// 今のファイルを書き出す。
	fn flush(&mut self) -> io::Result<()> {
		self.file.flush()
	}
}

/// 今の現地時刻を返す。現地時刻のずれが分からなければ UTC。
///
/// # 例
/// `let now = local_now();`
pub fn local_now() -> OffsetDateTime {
	OffsetDateTime::now_local().unwrap_or_else(|_| OffsetDateTime::now_utc())
}

/// 日付のファイル名を作る。
///
/// # 例
/// `assert_eq!(file_name("a", "log", date), "a.2026-12-03.log");`
fn file_name(prefix: &str, suffix: &str, date: Date) -> String {
	format!(
		"{prefix}.{:04}-{:02}-{:02}.{suffix}",
		date.year(),
		u8::from(date.month()),
		date.day()
	)
}

/// ファイル名から日付を読む。同じ形の名前でなければ None。
///
/// # 例
/// `assert_eq!(parse_file_date("a.2026-12-03.log", "a", "log"), Some(date));`
fn parse_file_date(name: &str, prefix: &str, suffix: &str) -> Option<Date> {
	let middle = name
		.strip_prefix(prefix)?
		.strip_prefix('.')?
		.strip_suffix(suffix)?
		.strip_suffix('.')?;
	if middle.len() != DATE_LEN {
		return None;
	}
	let mut parts = middle.split('-');
	let year: i32 = parts.next()?.parse().ok()?;
	let month: u8 = parts.next()?.parse().ok()?;
	let day: u8 = parts.next()?.parse().ok()?;
	if parts.next().is_some() {
		return None;
	}
	Date::from_calendar_date(year, Month::try_from(month).ok()?, day).ok()
}

/// `now` の翌日の 0 時 (`now` と同じずれ) を返す。暦の終わりでは遠い未来にする (替えない)。
///
/// # 例
/// `let next = next_midnight(now);`
fn next_midnight(now: OffsetDateTime) -> OffsetDateTime {
	match now.date().next_day() {
		Some(next) => next.with_time(Time::MIDNIGHT).assume_offset(now.offset()),
		None => OffsetDateTime::new_utc(Date::MAX, Time::MIDNIGHT),
	}
}

/// 追記で開く (無ければ作る)。
///
/// # 例
/// `let file = open_append(&path)?;`
fn open_append(path: &Path) -> io::Result<File> {
	OpenOptions::new().create(true).append(true).open(path)
}

#[cfg(test)]
mod tests {
	use super::*;
	use time::macros::datetime;

	#[test]
	fn file_name_round_trips() {
		let date = Date::from_calendar_date(2026, Month::December, 3).unwrap();
		let name = file_name("watapachi-bot", "log", date);
		assert_eq!(name, "watapachi-bot.2026-12-03.log");
		assert_eq!(parse_file_date(&name, "watapachi-bot", "log"), Some(date));
	}

	#[test]
	fn parse_rejects_other_names() {
		for name in [
			"watapachi-bot.log",
			"watapachi-bot.2026-12-03.txt",
			"other.2026-12-03.log",
			"watapachi-bot.2026-13-03.log",
			"watapachi-bot.2026-12-3.log",
			"stop-before-reboot.log",
		] {
			assert_eq!(
				parse_file_date(name, "watapachi-bot", "log"),
				None,
				"{name}"
			);
		}
	}

	#[test]
	fn next_midnight_keeps_the_offset() {
		let now = datetime!(2026-12-02 23:59:59 +09:00);
		assert_eq!(next_midnight(now), datetime!(2026-12-03 00:00:00 +09:00));
	}
}

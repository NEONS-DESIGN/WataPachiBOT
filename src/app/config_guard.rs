//! 画面から保存した設定の履歴と、起動できなかったときの自動の巻き戻し。
//! - 保存のたびに、それまでの内容を `<state>/config-history/` へ日時の名前で写す (新しい `HISTORY_KEEP` 個を残す)
//! - 保存したら `<state>/config-pending.json` に、最後に起動できた設定の写しの名前と、起動を試した回数を書く
//! - 起動の始め (設定を読む前) に `before_load` を呼ぶ。記録があれば回数を数え、次のときは前の設定へ戻す
//!   - 設定の読み取りか検査に失敗した (すぐ戻す)
//!   - `MAX_UNFINISHED_STARTS` 回続けて、起動の準備が終わる前に止まった
//! - 起動の準備が終わったら `confirm_started` で記録を消す
//! - 戻したことは `<state>/config-rollback.json` に残し、画面で知らせる
//! - 記録が無ければ何もしない (手で書き換えた設定は戻さない)
//! - ログの初期化の前に呼ぶ処理があるため、ここではログを出さずに結果で返す
//!
//! 呼び出し方:
//! ```ignore
//! let guard = ConfigGuard::new(Path::new("config.toml"), Path::new("data"));
//! if let Some(rollback) = guard.before_load(check)? { eprintln!("{}", rollback.reason); }
//! ```

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use time::macros::format_description;
use time::{OffsetDateTime, PrimitiveDateTime};

use crate::config::{Config, ConfigError};
use crate::db::now_secs;
use crate::logging::local_daily::local_now;

/// 履歴のディレクトリの名前。
const HISTORY_DIR: &str = "config-history";
/// 起動の確認を待っている保存の記録。
const PENDING_FILE: &str = "config-pending.json";
/// 前の設定へ戻した記録。
const ROLLBACK_FILE: &str = "config-rollback.json";
/// 残す履歴の数。
pub const HISTORY_KEEP: usize = 30;
/// 起動の準備が終わらずに止まった回数の上限。この回数に達した後の起動で戻す
pub const MAX_UNFINISHED_STARTS: u32 = 2;
/// 履歴のファイルの拡張子。
const HISTORY_SUFFIX: &str = ".toml";
/// 起動できなかった設定の写しに付ける印。
const FAILED_MARK: &str = "-failed";
/// 履歴の名前の日時の書式。
const NAME_FORMAT: &[time::format_description::BorrowedFormatItem<'_>] =
	format_description!("[year][month][day]-[hour][minute][second]-[subsecond digits:3]");
/// 起動しきれなかったために戻したときの理由。
const REASON_UNFINISHED: &str = "保存した設定で、起動が 2 回続けて終わりませんでした";

/// 起動の確認を待っている保存の記録。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pending {
	/// 最後に起動できた設定の写しの名前
	backup: String,
	/// 保存の後に起動を試した回数
	attempts: u32,
}

/// 前の設定へ戻した記録。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rollback {
	/// 戻した UNIX 秒
	pub at: i64,
	/// 戻した理由
	pub reason: String,
	/// 起動できなかった設定の写しの名前。写せなければ None
	pub failed: Option<String>,
}

/// 履歴の 1 件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HistoryItem {
	/// ファイルの名前 (`read` に渡す)
	pub name: String,
	/// 写した日時 (`YYYY-MM-DD HH:MM:SS`、現地時刻)
	pub at: String,
	/// 起動できなかった設定か
	pub failed: bool,
}

/// 設定の写しの置き場。
#[derive(Debug, Clone)]
pub struct ConfigHistory {
	dir: PathBuf,
}

impl ConfigHistory {
	/// 内容を写し、古いものを消す。
	///
	/// # 引数
	/// - `text`: 設定の内容
	/// - `failed`: 起動できなかった設定か
	///
	/// # 戻り値
	/// 写しの名前
	///
	/// # エラー
	/// ディレクトリかファイルを作れない (古いものを消せないだけなら成功にする)
	///
	/// # 例
	/// `let name = history.store(&text, false)?;`
	pub fn store(&self, text: &str, failed: bool) -> io::Result<String> {
		fs::create_dir_all(&self.dir)?;
		let mark = if failed { FAILED_MARK } else { "" };
		let mut at = local_now();
		loop {
			let stamp = at.format(NAME_FORMAT).map_err(io::Error::other)?;
			// 同じ時刻の写しは印の有無によらず 1 つにする (名前の順と作った順をそろえるため)
			if !self.taken(&stamp) {
				let name = format!("{stamp}{mark}{HISTORY_SUFFIX}");
				replace_file(&self.dir.join(&name), text.as_bytes())?;
				self.prune();
				return Ok(name);
			}
			at += time::Duration::milliseconds(1);
		}
	}

	/// その時刻の写しが既にあるか。
	fn taken(&self, stamp: &str) -> bool {
		["", FAILED_MARK].iter().any(|mark| {
			self.dir
				.join(format!("{stamp}{mark}{HISTORY_SUFFIX}"))
				.exists()
		})
	}

	/// 新しい順に一覧を返す。ディレクトリが無ければ空。
	///
	/// # 例
	/// `for item in history.list() { println!("{}", item.name); }`
	pub fn list(&self) -> Vec<HistoryItem> {
		let Ok(entries) = fs::read_dir(&self.dir) else {
			return Vec::new();
		};
		let mut items: Vec<HistoryItem> = entries
			.flatten()
			.filter_map(|entry| parse_name(entry.file_name().to_str()?))
			.collect();
		items.sort_by(|a, b| b.name.cmp(&a.name));
		items
	}

	/// 写しを読む。
	///
	/// # 引数
	/// - `name`: `list` の名前。書式に合わない名前 (パスを含むものなど) は断る
	///
	/// # エラー
	/// 名前が書式に合わない (`InvalidInput`)、読めない
	///
	/// # 例
	/// `let text = history.read("20261230-101500-000.toml")?;`
	pub fn read(&self, name: &str) -> io::Result<String> {
		if parse_name(name).is_none() {
			return Err(io::Error::new(
				io::ErrorKind::InvalidInput,
				"履歴の名前が不正です",
			));
		}
		fs::read_to_string(self.dir.join(name))
	}

	/// `HISTORY_KEEP` 個より古い写しを消す。起動の確認を待つ記録が指す写しは残す。消せないものは残す。
	fn prune(&self) {
		let kept = self
			.dir
			.parent()
			.and_then(|state| {
				read_json::<Pending>(&state.join(PENDING_FILE))
					.ok()
					.flatten()
			})
			.map(|pending| pending.backup);
		for item in self.list().into_iter().skip(HISTORY_KEEP) {
			if kept.as_deref() != Some(item.name.as_str()) {
				let _ = fs::remove_file(self.dir.join(item.name));
			}
		}
	}
}

/// 設定の保存の記録と巻き戻し。
#[derive(Debug, Clone)]
pub struct ConfigGuard {
	config: PathBuf,
	state: PathBuf,
}

impl ConfigGuard {
	/// 設定ファイルと、記録の置き場を指す値を作る。ファイルには触れない。
	///
	/// # 引数
	/// - `config`: config.toml
	/// - `state`: 記録と履歴を置くディレクトリ
	///
	/// # 例
	/// `let guard = ConfigGuard::new(Path::new("config.toml"), Path::new("data"));`
	pub fn new(config: &Path, state: &Path) -> Self {
		Self {
			config: config.to_path_buf(),
			state: state.to_path_buf(),
		}
	}

	/// 設定ファイルのパス。
	pub fn config_path(&self) -> &Path {
		&self.config
	}

	/// 履歴の置き場。
	///
	/// # 例
	/// `let items = guard.history().list();`
	pub fn history(&self) -> ConfigHistory {
		ConfigHistory {
			dir: self.state.join(HISTORY_DIR),
		}
	}

	/// 起動の確認を待っている保存があるか。
	///
	/// # 例
	/// `if guard.has_pending() { /* 二重起動でないことを確かめてから before_load */ }`
	pub fn has_pending(&self) -> bool {
		self.pending_path().exists()
	}

	/// 起動の始めに呼ぶ。保存の記録があれば回数を数え、要るなら前の設定へ戻す。
	///
	/// - 動いている Bot があるときに呼ばないこと (その Bot の設定を戻してしまうため)
	///
	/// # 引数
	/// - `check`: 設定を読んで検査する処理。失敗の理由を返す
	///
	/// # 戻り値
	/// 戻したらその記録。戻さなければ None
	///
	/// # エラー
	/// 記録の読み書き、写しからの書き戻しの失敗。呼び出し側は起動を続けてよい
	///
	/// # 例
	/// `let rollback = guard.before_load(check_config)?;`
	pub fn before_load(
		&self,
		check: impl Fn(&Path) -> Result<(), String>,
	) -> io::Result<Option<Rollback>> {
		let Some(mut pending) = read_json::<Pending>(&self.pending_path())? else {
			return Ok(None);
		};
		if let Err(reason) = check(&self.config) {
			return self.roll_back(&pending, reason).map(Some);
		}
		if pending.attempts >= MAX_UNFINISHED_STARTS {
			return self
				.roll_back(&pending, REASON_UNFINISHED.to_owned())
				.map(Some);
		}
		pending.attempts += 1;
		write_json(&self.pending_path(), &pending)?;
		Ok(None)
	}

	/// 最後に起動できた設定を書き戻し、記録を残す。
	///
	/// # 引数
	/// - `pending`: 保存の記録
	/// - `reason`: 戻す理由
	///
	/// # エラー
	/// 写しを読めない、設定を書けない
	fn roll_back(&self, pending: &Pending, reason: String) -> io::Result<Rollback> {
		let history = self.history();
		let backup = history.read(&pending.backup)?;
		let failed = fs::read_to_string(&self.config)
			.and_then(|text| history.store(&text, true))
			.ok();
		replace_file(&self.config, backup.as_bytes())?;
		let rollback = Rollback {
			at: now_secs(),
			reason,
			failed,
		};
		// 設定は戻せたため、ここからの失敗で起動を止めない
		let _ = write_json(&self.state.join(ROLLBACK_FILE), &rollback);
		let _ = fs::remove_file(self.pending_path());
		Ok(rollback)
	}

	/// 起動の確認を待っている保存があれば、その戻す先の内容。無い、または読めなければ None。
	///
	/// # 例
	/// `let base = guard.pending_target().or(started);`
	pub fn pending_target(&self) -> Option<String> {
		let pending = read_json::<Pending>(&self.pending_path()).ok().flatten()?;
		self.history().read(&pending.backup).ok()
	}

	/// 新しい内容を保存する。それまでの内容を履歴に写し、起動の確認を待つ記録を書いてから置き換える。
	///
	/// - 戻す先の内容 (`target`) が今の内容や前の写しと違えば、それも写して戻す先にする
	/// - `target` が無ければ、前の保存の戻す先を保つ。前の保存も無ければ今の内容を戻す先にする
	/// - 置き換えられなければ、起動の確認を待つ記録を保存の前に戻す (手で書き換えた設定を後で戻さないため)
	///
	/// # 引数
	/// - `current`: それまでの内容
	/// - `next`: 新しい内容 (検査は済ませておく)
	/// - `target`: 起動できなかったときに戻す先の内容。前の保存がまだ起動で確かめられていなければ、
	///   `pending_target` を元に作る。分からなければ None
	///
	/// # エラー
	/// 写し、記録、置き換えのどれかの失敗。どの失敗でも設定は変わらない
	///
	/// # 例
	/// `guard.save(&before, &after, Some(&started))?;`
	pub fn save(&self, current: &str, next: &str, target: Option<&str>) -> io::Result<()> {
		let history = self.history();
		let previous = read_json::<Pending>(&self.pending_path()).ok().flatten();
		let previous_target = self.pending_target();
		let kept = match &previous {
			Some(pending) if target.is_none() || target == previous_target.as_deref() => {
				Some(pending.backup.clone())
			}
			_ => match target.filter(|target| *target != current) {
				Some(target) => Some(history.store(target, false)?),
				None => None,
			},
		};
		let stored = history.store(current, false)?;
		let backup = kept.unwrap_or(stored);
		// 回数を 0 に戻す。今の起動の確認 (`confirm_started`) で、まだ試していない内容の記録を消さないため
		write_json(
			&self.pending_path(),
			&Pending {
				backup,
				attempts: 0,
			},
		)?;
		replace_file(&self.config, next.as_bytes()).inspect_err(|_| {
			// 戻せなくても、返すのは置き換えの失敗のほうにする
			let _ = match &previous {
				Some(pending) => write_json(&self.pending_path(), pending),
				None => fs::remove_file(self.pending_path()),
			};
		})
	}

	/// 起動の準備が終わったことを記録する (起動の確認を待つ記録を消す)。
	///
	/// - この起動の後に保存された内容の記録は残す (次の起動で確かめるため)
	///
	/// # 例
	/// `guard.confirm_started();`
	pub fn confirm_started(&self) {
		let tried = read_json::<Pending>(&self.pending_path())
			.ok()
			.flatten()
			.is_none_or(|pending| pending.attempts > 0);
		if tried {
			let _ = fs::remove_file(self.pending_path());
		}
	}

	/// 前の設定へ戻した記録。無い、または読めなければ None。
	///
	/// # 例
	/// `if let Some(rollback) = guard.rollback() { println!("{}", rollback.reason); }`
	pub fn rollback(&self) -> Option<Rollback> {
		read_json(&self.state.join(ROLLBACK_FILE)).ok().flatten()
	}

	/// 前の設定へ戻した記録を消す (利用者が知らせを閉じた、または新しく保存した)。
	///
	/// # 例
	/// `guard.dismiss_rollback();`
	pub fn dismiss_rollback(&self) {
		let _ = fs::remove_file(self.state.join(ROLLBACK_FILE));
	}

	/// 起動の確認を待つ記録のパス。
	fn pending_path(&self) -> PathBuf {
		self.state.join(PENDING_FILE)
	}
}

/// 設定ファイルを読んで検査し、失敗の理由を利用者向けの文にする。
///
/// # 引数
/// - `path`: 設定ファイル
///
/// # エラー
/// 読めない、解釈できない、値が不正。文にパスは含めない
///
/// # 例
/// `guard.before_load(check_config)?;`
pub fn check_config(path: &Path) -> Result<(), String> {
	Config::load(path)
		.map(drop)
		.map_err(|error| describe_config_error(&error))
}

/// 設定のエラーを、パスを含まない文にする。
///
/// # 引数
/// - `error`: 設定のエラー
///
/// # 例
/// `let text = describe_config_error(&error);`
pub fn describe_config_error(error: &ConfigError) -> String {
	match error {
		ConfigError::Read { .. } => "設定ファイルを読めません".to_owned(),
		ConfigError::Parse { source, .. } => {
			format!("設定ファイルを解釈できません: {}", source.message())
		}
		ConfigError::Invalid { key, reason } => format!("{key}: {reason}"),
		other => other.to_string(),
	}
}

/// 履歴の名前を解釈する。書式に合わなければ None。
fn parse_name(name: &str) -> Option<HistoryItem> {
	let stem = name.strip_suffix(HISTORY_SUFFIX)?;
	let (stamp, failed) = match stem.strip_suffix(FAILED_MARK) {
		Some(stamp) => (stamp, true),
		None => (stem, false),
	};
	let at = PrimitiveDateTime::parse(stamp, NAME_FORMAT).ok()?;
	let shown = at
		.format(format_description!(
			"[year]-[month]-[day] [hour]:[minute]:[second]"
		))
		.ok()?;
	Some(HistoryItem {
		name: name.to_owned(),
		at: shown,
		failed,
	})
}

/// ファイルを一時ファイル経由で置き換える (途中で止まっても、前か後のどちらかの内容になる)。
///
/// # 引数
/// - `path`: 書くファイル。親のディレクトリは無ければ作る
/// - `bytes`: 内容
///
/// # エラー
/// 書けない、置き換えられない (ほかのプログラムが開いているなど)
///
/// # 例
/// `replace_file(Path::new("config.toml"), text.as_bytes())?;`
pub fn replace_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
	use std::io::Write as _;
	if let Some(parent) = path.parent() {
		if !parent.as_os_str().is_empty() {
			fs::create_dir_all(parent)?;
		}
	}
	let mut name = path.as_os_str().to_owned();
	name.push(".tmp");
	let tmp = PathBuf::from(name);
	let mut file = fs::File::create(&tmp)?;
	file.write_all(bytes)?;
	file.sync_all()?;
	drop(file);
	fs::rename(&tmp, path).inspect_err(|_| {
		let _ = fs::remove_file(&tmp);
	})
}

/// JSON のファイルを読む。無ければ None。
fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
	match fs::read(path) {
		Ok(bytes) => serde_json::from_slice(&bytes)
			.map(Some)
			.map_err(io::Error::other),
		Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
		Err(error) => Err(error),
	}
}

/// 値を JSON のファイルに書く。
fn write_json<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
	let bytes = serde_json::to_vec_pretty(value).map_err(io::Error::other)?;
	replace_file(path, &bytes)
}

/// UNIX 秒を現地時刻に直す。範囲の外なら None。
///
/// # 例
/// `let local = local_time(now_secs());`
pub fn local_time(unix_secs: i64) -> Option<OffsetDateTime> {
	OffsetDateTime::from_unix_timestamp(unix_secs)
		.ok()
		.map(|at| at.to_offset(local_now().offset()))
}

#[cfg(test)]
mod tests {
	use super::*;

	/// 一時ディレクトリに、中身が `text` の設定を置く。
	fn setup(text: &str) -> (tempfile::TempDir, ConfigGuard) {
		let dir = tempfile::tempdir().unwrap();
		let config = dir.path().join("config.toml");
		fs::write(&config, text).unwrap();
		let guard = ConfigGuard::new(&config, &dir.path().join("data"));
		(dir, guard)
	}

	/// `bad` を含む設定を断る検査。
	fn check(path: &Path) -> Result<(), String> {
		let text = fs::read_to_string(path).unwrap();
		if text.contains("bad") {
			Err("だめな設定".to_owned())
		} else {
			Ok(())
		}
	}

	fn text(guard: &ConfigGuard) -> String {
		fs::read_to_string(guard.config_path()).unwrap()
	}

	#[test]
	fn no_record_changes_nothing() {
		let (_dir, guard) = setup("bad by hand");
		assert_eq!(guard.before_load(check).unwrap(), None);
		assert_eq!(text(&guard), "bad by hand");
		assert_eq!(guard.rollback(), None);
	}

	#[test]
	fn broken_config_is_rolled_back_at_once() {
		let (_dir, guard) = setup("one");
		guard.save("one", "bad", None).unwrap();
		let rollback = guard.before_load(check).unwrap().expect("戻す");
		assert_eq!(rollback.reason, "だめな設定");
		assert_eq!(text(&guard), "one");
		assert!(!guard.has_pending());
		assert_eq!(guard.rollback(), Some(rollback.clone()));
		let failed = rollback.failed.expect("だめだった設定の写し");
		assert_eq!(guard.history().read(&failed).unwrap(), "bad");
		assert!(guard.history().list().iter().any(|item| item.failed));
	}

	#[test]
	fn third_unfinished_start_rolls_back() {
		let (_dir, guard) = setup("one");
		guard.save("one", "two", None).unwrap();
		assert_eq!(guard.before_load(check).unwrap(), None);
		assert_eq!(guard.before_load(check).unwrap(), None);
		assert_eq!(text(&guard), "two");
		assert!(guard.before_load(check).unwrap().is_some());
		assert_eq!(text(&guard), "one");
	}

	#[test]
	fn second_save_keeps_the_last_started_backup() {
		let (_dir, guard) = setup("one");
		guard.save("one", "two", None).unwrap();
		guard.save("two", "bad", None).unwrap();
		assert!(guard.before_load(check).unwrap().is_some());
		assert_eq!(text(&guard), "one");
	}

	#[test]
	fn save_during_startup_is_not_confirmed_by_it() {
		let (_dir, guard) = setup("one");
		guard.save("one", "two", None).unwrap();
		guard.before_load(check).unwrap();
		// 起動の準備が終わる前に、画面から別の内容を保存した
		guard.save("two", "bad", None).unwrap();
		guard.confirm_started();
		assert!(guard.before_load(check).unwrap().is_some());
		assert_eq!(text(&guard), "one");
	}

	/// ほかのプログラムが設定を開いていて置き換えられなかったら、巻き戻しの記録も前のままにすること。
	#[test]
	fn failed_save_leaves_the_record_as_it_was() {
		use std::os::windows::fs::OpenOptionsExt as _;
		/// 読み取りの共有だけを許す (置き換えと削除を断る)
		const FILE_SHARE_READ: u32 = 1;
		let (_dir, guard) = setup("one");
		let refuse = |next: &str| {
			let _held = fs::OpenOptions::new()
				.read(true)
				.share_mode(FILE_SHARE_READ)
				.open(guard.config_path())
				.unwrap();
			guard.save(&text(&guard), next, None).unwrap_err();
		};
		refuse("two");
		assert!(!guard.has_pending());
		assert_eq!(text(&guard), "one");

		guard.save("one", "two", None).unwrap();
		guard.before_load(check).unwrap();
		refuse("three");
		// 起動を試した回数も戻り、今の起動の確認で記録が消える
		guard.confirm_started();
		assert!(!guard.has_pending());
	}

	#[test]
	fn hand_edited_config_is_not_the_rollback_target() {
		let (_dir, guard) = setup("bad by hand");
		guard
			.save("bad by hand", "bad too", Some("started"))
			.unwrap();
		assert!(guard.before_load(check).unwrap().is_some());
		assert_eq!(text(&guard), "started");
		// 手で書いた内容も履歴から取り戻せる
		let history = guard.history();
		let texts: Vec<String> = history
			.list()
			.iter()
			.map(|item| history.read(&item.name).unwrap())
			.collect();
		assert_eq!(texts, ["bad too", "bad by hand", "started"]);
	}

	#[test]
	fn confirm_started_clears_the_record() {
		let (_dir, guard) = setup("one");
		guard.save("one", "two", None).unwrap();
		guard.before_load(check).unwrap();
		guard.confirm_started();
		for _ in 0..5 {
			assert_eq!(guard.before_load(check).unwrap(), None);
		}
		assert_eq!(text(&guard), "two");
	}

	#[test]
	fn history_keeps_thirty_and_the_backup() {
		let (_dir, guard) = setup("0");
		for n in 0..40 {
			guard
				.save(&n.to_string(), &(n + 1).to_string(), None)
				.unwrap();
		}
		// 新しい 30 個と、戻す先として指されている最初の写し
		let items = guard.history().list();
		assert_eq!(items.len(), HISTORY_KEEP + 1);
		assert_eq!(guard.history().read(&items[0].name).unwrap(), "39");
		assert_eq!(guard.history().read(&items[30].name).unwrap(), "0");
	}

	#[test]
	fn read_rejects_names_outside_the_format() {
		let (_dir, guard) = setup("one");
		for name in [
			"..\\..\\.env",
			"../config.toml",
			"config.toml",
			"",
			"20261230-101500-000.toml/../x",
			"C:\\x.toml",
		] {
			let error = guard.history().read(name).unwrap_err();
			assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name}");
		}
	}
}

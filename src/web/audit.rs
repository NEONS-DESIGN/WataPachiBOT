//! 管理画面の操作の記録。
//! - `<logs>/web-audit.YYYY-MM-DD.log` に、1 行 1 件の JSON で追記する。残す日数はログと同じで、`MIN_RETENTION_DAYS` を下回らない
//! - 書き込みは専用のスレッドで行い、終わるまで待つ (tokio のタスクを止めず、順序と終了の前の書き出しを保つため)
//! - 書けなくても操作は止めず、ログに警告を残す
//!
//! 呼び出し方:
//! ```ignore
//! let audit = Audit::open(Path::new("logs"), 30)?;
//! audit.record(peer, "restart", "", true, "").await;
//! ```

use std::fs;
use std::io::{self, Write as _};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use time::macros::format_description;

use super::tail::tail;
use crate::logging::local_daily::{local_now, LocalDailyFile};

/// ファイル名の前置き。
const PREFIX: &str = "web-audit";
/// ファイル名の拡張子。
const SUFFIX: &str = "log";
/// 残す日数の下限。ログの保持日数は画面から変えられるため、それで操作の記録まで消せないようにする
const MIN_RETENTION_DAYS: u32 = 30;

/// 記録の 1 件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
	/// 日時 (現地時刻)
	pub at: String,
	/// 接続元
	pub ip: Ipv4Addr,
	/// 操作の名前
	pub action: String,
	/// 対象 (サーバーの ID など)。無ければ空
	pub target: String,
	pub ok: bool,
	/// 結果や変更の内容
	pub detail: String,
}

/// 操作の記録の書き手。
pub struct Audit {
	dir: PathBuf,
	file: Arc<Mutex<LocalDailyFile>>,
}

impl Audit {
	/// 今日のファイルを開く。
	///
	/// # 引数
	/// - `dir`: ログのディレクトリ
	/// - `retention_days`: ログを残す日数。0 なら消さない
	///
	/// # エラー
	/// ディレクトリかファイルを作れない
	///
	/// # 例
	/// `let audit = Audit::open(&config.paths.logs, config.bot.log_retention_days)?;`
	pub fn open(dir: &Path, retention_days: u32) -> io::Result<Self> {
		fs::create_dir_all(dir)?;
		let keep = (retention_days > 0).then(|| retention_days.max(MIN_RETENTION_DAYS) as usize);
		Ok(Self {
			dir: dir.to_path_buf(),
			file: Arc::new(Mutex::new(LocalDailyFile::new(dir, PREFIX, SUFFIX, keep)?)),
		})
	}

	/// 1 件を書き、書き終えるまで待つ。
	///
	/// # 引数
	/// - `ip`: 接続元
	/// - `action`: 操作の名前
	/// - `target`: 対象。無ければ空
	/// - `ok`: 成功したか
	/// - `detail`: 結果や変更の内容。パスワードなどの秘密を入れないこと
	///
	/// # 例
	/// `audit.record(peer, "login", "", false, "パスワードが違います").await;`
	pub async fn record(&self, ip: Ipv4Addr, action: &str, target: &str, ok: bool, detail: &str) {
		let at = local_now()
			.format(format_description!(
				"[year]-[month]-[day] [hour]:[minute]:[second]"
			))
			.unwrap_or_default();
		let entry = AuditEntry {
			at,
			ip,
			action: action.to_owned(),
			target: target.to_owned(),
			ok,
			detail: detail.to_owned(),
		};
		let file = Arc::clone(&self.file);
		let written = tokio::task::spawn_blocking(move || {
			let line = serde_json::to_string(&entry).map_err(io::Error::other)?;
			let mut file = file.lock().unwrap_or_else(PoisonError::into_inner);
			file.write_all(format!("{line}\n").as_bytes())?;
			file.flush()
		})
		.await
		.map_err(io::Error::other)
		.flatten();
		if let Err(error) = written {
			tracing::warn!(%error, action, "管理画面の操作を記録できません");
		}
	}

	/// 残っている記録から、条件に合うものを新しい順に読む。解釈できない行は飛ばす。
	///
	/// - 1 日分は、ファイルの末尾の 2MB までを読む (ログの読み取りの上限と同じ)
	///
	/// # 引数
	/// - `offset`: 飛ばす件数
	/// - `limit`: 返す最大の件数
	/// - `wanted`: 条件に合えば真を返す関数
	///
	/// # 戻り値
	/// 条件に合う全体の件数と、`offset` からの `limit` 件まで
	///
	/// # 例
	/// `let (total, entries) = audit.search(0, 50, |entry| !entry.ok);`
	pub fn search(
		&self,
		offset: usize,
		limit: usize,
		wanted: impl Fn(&AuditEntry) -> bool,
	) -> (usize, Vec<AuditEntry>) {
		let Ok(entries) = fs::read_dir(&self.dir) else {
			return (0, Vec::new());
		};
		let mut names: Vec<String> = entries
			.flatten()
			.filter_map(|entry| entry.file_name().into_string().ok())
			.filter(|name| {
				name.starts_with(&format!("{PREFIX}.")) && name.ends_with(&format!(".{SUFFIX}"))
			})
			.collect();
		names.sort_unstable_by(|a, b| b.cmp(a));
		let mut total = 0;
		let mut found = Vec::new();
		for name in names {
			let Ok(lines) = tail(&self.dir.join(name), usize::MAX) else {
				continue;
			};
			for entry in lines
				.iter()
				.rev()
				.filter_map(|line| serde_json::from_str(line).ok())
				.filter(|entry| wanted(entry))
			{
				if total >= offset && found.len() < limit {
					found.push(entry);
				}
				total += 1;
			}
		}
		(total, found)
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;

	#[test]
	fn short_log_retention_does_not_erase_records() {
		let dir = tempfile::tempdir().unwrap();
		for day in 1..=40 {
			let date = time::Date::from_ordinal_date(2026, day).unwrap();
			fs::write(dir.path().join(format!("{PREFIX}.{date}.{SUFFIX}")), "").unwrap();
		}
		let _audit = Audit::open(dir.path(), 1).unwrap();
		let left = fs::read_dir(dir.path()).unwrap().count();
		assert_eq!(left, MIN_RETENTION_DAYS as usize);
	}

	#[tokio::test]
	async fn records_are_read_back_newest_first() {
		let dir = tempfile::tempdir().unwrap();
		let audit = Audit::open(dir.path(), 30).unwrap();
		let ip = Ipv4Addr::new(192, 168, 0, 2);
		for n in 0..5 {
			audit
				.record(ip, "skip", &n.to_string(), n % 2 == 0, "改行\nを含む")
				.await;
		}
		let (total, found) = audit.search(0, 3, |_| true);
		assert_eq!(total, 5);
		let targets: Vec<&str> = found.iter().map(|entry| entry.target.as_str()).collect();
		assert_eq!(targets, ["4", "3", "2"]);
		assert_eq!((found[0].ok, found[1].ok), (true, false));
		assert_eq!(found[0].detail, "改行\nを含む");
	}

	/// 書き込みが待たされても、同じスレッドのほかのタスクが進むこと。順序は呼んだ順のままであること。
	#[tokio::test]
	async fn waiting_to_write_does_not_stop_other_tasks() {
		let dir = tempfile::tempdir().unwrap();
		let audit = Audit::open(dir.path(), 30).unwrap();
		let ip = Ipv4Addr::new(192, 168, 0, 2);
		let file = Arc::clone(&audit.file);
		let (held, ready) = std::sync::mpsc::channel();
		let holder = std::thread::spawn(move || {
			let _file = file.lock().unwrap();
			held.send(()).unwrap();
			std::thread::sleep(Duration::from_millis(500));
		});
		ready.recv().unwrap();
		let began = std::time::Instant::now();
		let write = async {
			for n in 0..3 {
				audit.record(ip, "skip", &n.to_string(), true, "").await;
			}
		};
		let ((), other) = tokio::join!(write, async {
			tokio::task::yield_now().await;
			began.elapsed()
		});
		assert!(other < Duration::from_millis(250), "{other:?}");
		holder.join().unwrap();
		let (_, found) = audit.search(0, 3, |_| true);
		let targets: Vec<&str> = found.iter().map(|entry| entry.target.as_str()).collect();
		assert_eq!(targets, ["2", "1", "0"]);
	}

	#[test]
	fn search_counts_matches_across_days_and_pages_through_them() {
		let dir = tempfile::tempdir().unwrap();
		let line = |target: &str, ok: bool| {
			format!(
				r#"{{"at":"x","ip":"192.168.0.2","action":"skip","target":"{target}","ok":{ok},"detail":""}}"#
			)
		};
		let old = format!("{}\n壊れた行\n{}\n", line("1", true), line("2", false));
		let new = format!("{}\n{}\n", line("3", true), line("4", true));
		fs::write(dir.path().join("web-audit.2026-01-01.log"), old).unwrap();
		fs::write(dir.path().join("web-audit.2026-01-02.log"), new).unwrap();
		let audit = Audit::open(dir.path(), 0).unwrap();
		let read = |offset, limit| {
			let (total, found) = audit.search(offset, limit, |entry| entry.ok);
			let targets: Vec<String> = found.into_iter().map(|entry| entry.target).collect();
			(total, targets)
		};
		assert_eq!(read(0, 2), (3, vec!["4".to_owned(), "3".to_owned()]));
		assert_eq!(read(2, 2), (3, vec!["1".to_owned()]));
		assert_eq!(read(4, 2), (3, vec![]));
	}
}

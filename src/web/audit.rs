//! 管理画面の操作の記録。
//! - `<logs>/web-audit.YYYY-MM-DD.log` に、1 行 1 件の JSON で追記する。残す日数はログと同じで、`MIN_RETENTION_DAYS` を下回らない
//! - 書けなくても操作は止めず、ログに警告を残す
//!
//! 呼び出し方:
//! ```ignore
//! let audit = Audit::open(Path::new("logs"), 30)?;
//! audit.record(peer, "restart", "", true, "");
//! ```

use std::fs;
use std::io::{self, Write as _};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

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
	file: Mutex<LocalDailyFile>,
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
			file: Mutex::new(LocalDailyFile::new(dir, PREFIX, SUFFIX, keep)?),
		})
	}

	/// 1 件を書く。
	///
	/// # 引数
	/// - `ip`: 接続元
	/// - `action`: 操作の名前
	/// - `target`: 対象。無ければ空
	/// - `ok`: 成功したか
	/// - `detail`: 結果や変更の内容。パスワードなどの秘密を入れないこと
	///
	/// # 例
	/// `audit.record(peer, "login", "", false, "パスワードが違います");`
	pub fn record(&self, ip: Ipv4Addr, action: &str, target: &str, ok: bool, detail: &str) {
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
		let written = serde_json::to_string(&entry)
			.map_err(io::Error::other)
			.and_then(|line| {
				let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
				file.write_all(format!("{line}\n").as_bytes())?;
				file.flush()
			});
		if let Err(error) = written {
			tracing::warn!(%error, action, "管理画面の操作を記録できません");
		}
	}

	/// 新しい順に `limit` 件までを読む。解釈できない行は飛ばす。
	///
	/// # 引数
	/// - `limit`: 最大の件数
	///
	/// # 例
	/// `let entries = audit.recent(200);`
	pub fn recent(&self, limit: usize) -> Vec<AuditEntry> {
		let Ok(entries) = fs::read_dir(&self.dir) else {
			return Vec::new();
		};
		let mut names: Vec<String> = entries
			.flatten()
			.filter_map(|entry| entry.file_name().into_string().ok())
			.filter(|name| {
				name.starts_with(&format!("{PREFIX}.")) && name.ends_with(&format!(".{SUFFIX}"))
			})
			.collect();
		names.sort_unstable_by(|a, b| b.cmp(a));
		let mut found = Vec::new();
		for name in names {
			let Ok(lines) = tail(&self.dir.join(name), limit) else {
				continue;
			};
			let left = limit - found.len();
			found.extend(
				lines
					.iter()
					.rev()
					.filter_map(|line| serde_json::from_str(line).ok())
					.take(left),
			);
			if found.len() >= limit {
				break;
			}
		}
		found
	}
}

#[cfg(test)]
mod tests {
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

	#[test]
	fn records_are_read_back_newest_first() {
		let dir = tempfile::tempdir().unwrap();
		let audit = Audit::open(dir.path(), 30).unwrap();
		let ip = Ipv4Addr::new(192, 168, 0, 2);
		for n in 0..5 {
			audit.record(ip, "skip", &n.to_string(), n % 2 == 0, "改行\nを含む");
		}
		let found = audit.recent(3);
		let targets: Vec<&str> = found.iter().map(|entry| entry.target.as_str()).collect();
		assert_eq!(targets, ["4", "3", "2"]);
		assert_eq!((found[0].ok, found[1].ok), (true, false));
		assert_eq!(found[0].detail, "改行\nを含む");
	}
}

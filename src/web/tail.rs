//! 大きくなりうるログのファイルの末尾の読み取り。

use std::fs::File;
use std::io::{self, Read as _, Seek as _, SeekFrom};
use std::path::Path;

/// 末尾から読む大きさの上限 (バイト)。
const TAIL_BYTES: u64 = 2 * 1024 * 1024;

/// ファイルの末尾から `limit` 行までを、古い順に返す。
///
/// - 読む大きさは `TAIL_BYTES` まで。途中から読んだときの、欠けた最初の行は捨てる
///
/// # 引数
/// - `path`: 読むファイル
/// - `limit`: 最大の行数
///
/// # エラー
/// 開けない、読めない
///
/// # 例
/// `let lines = tail(Path::new("logs/a.log"), 1000)?;`
pub fn tail(path: &Path, limit: usize) -> io::Result<Vec<String>> {
	let mut file = File::open(path)?;
	let size = file.metadata()?.len();
	let start = size.saturating_sub(TAIL_BYTES);
	file.seek(SeekFrom::Start(start))?;
	let mut bytes = Vec::new();
	// 読む間に書き足されても、上限より多くは読まない
	file.take(TAIL_BYTES).read_to_end(&mut bytes)?;
	let text = String::from_utf8_lossy(&bytes);
	let lines: Vec<&str> = text.lines().skip(usize::from(start > 0)).collect();
	let from = lines.len().saturating_sub(limit);
	Ok(lines[from..]
		.iter()
		.map(|line| (*line).to_owned())
		.collect())
}

#[cfg(test)]
mod tests {
	use std::fs;

	use super::*;

	#[test]
	fn tail_returns_the_last_lines() {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("a.log");
		fs::write(&path, "1\n2\n3\n4\n").unwrap();
		assert_eq!(tail(&path, 2).unwrap(), ["3", "4"]);
		let long = format!("{}\nlast\n", "x".repeat(TAIL_BYTES as usize));
		fs::write(&path, long).unwrap();
		assert_eq!(tail(&path, 10).unwrap(), ["last"]);
	}
}

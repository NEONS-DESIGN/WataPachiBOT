//! PipeInput の子 (yt-dlp) の作業ディレクトリ。
//!
//! - yt-dlp は `-o -` で HLS を流すとき、断片を作業ディレクトリへ `--Frag<N>` として書き、
//!   標準出力へ流してから消す。曲の取り消しで子を終わらせると、書きかけの断片が残る
//! - 子ごとに根の下へ専用のディレクトリを作り、子の作業ディレクトリにする。入力を捨てたら消す
//! - 子の終了は入力を捨てた後に別スレッドで進むため、その場で消せないことがある。
//!   使い終えて消せなかったディレクトリは、次に子を起動するときと Bot の起動のときに消す
//! - 使用中の印は複製の間で共有する (更新で `PipeSpec` を複製して python を差し替えても、
//!   動いている子のディレクトリを消さない)
//!
//! 呼び出し方:
//! ```ignore
//! let dirs = PipeWorkDirs::new(config.paths.pipe_work.clone());
//! dirs.prepare()?; // 起動時。根を作り、前回の残りを消す
//! let work = dirs.acquire()?; // 子の起動のたびに
//! command.current_dir(work.path());
//! // work を入力と一緒に持ち、入力を捨てるときに一緒に捨てる
//! ```

use std::collections::HashSet;
use std::fs;
use std::io::Result as IoResult;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// 子ごとのディレクトリの名前の接頭辞。根の下でこの接頭辞のディレクトリだけを片付ける。
const DIR_PREFIX: &str = "pipe-";

/// 根と、使用中のディレクトリの印。複製しても同じ印を指す。
#[derive(Debug, Clone)]
pub struct PipeWorkDirs {
	root: PathBuf,
	shared: Arc<Shared>,
}

/// 複製の間で共有する状態。
#[derive(Debug, Default)]
struct Shared {
	/// 使用中のディレクトリの名前
	active: Mutex<HashSet<String>>,
	/// 次のディレクトリの番号
	next: AtomicU64,
}

impl PipeWorkDirs {
	/// 根を指す。ディレクトリはまだ作らない (`prepare` か `acquire` が作る)。
	///
	/// # 引数
	/// - `root`: 子ごとのディレクトリを置く根 (`paths.pipe_work`)
	///
	/// # 例
	/// `let dirs = PipeWorkDirs::new(PathBuf::from("data/pipe-work"));`
	pub fn new(root: PathBuf) -> PipeWorkDirs {
		PipeWorkDirs {
			root,
			shared: Arc::new(Shared::default()),
		}
	}

	/// 根を返す。
	///
	/// # 例
	/// `let root = dirs.root();`
	pub fn root(&self) -> &Path {
		&self.root
	}

	/// 根を作り、使用中でない子のディレクトリを消す。起動時に呼ぶ。
	///
	/// - 消せないディレクトリは飛ばす (次の `acquire` でもう一度試す)
	///
	/// # エラー
	/// 根を作れない場合
	///
	/// # 例
	/// `dirs.prepare()?;`
	pub fn prepare(&self) -> IoResult<()> {
		fs::create_dir_all(&self.root)?;
		self.sweep();
		Ok(())
	}

	/// 子のディレクトリを作り、使用中にする。
	///
	/// - 先に、使用中でない子のディレクトリを消す
	/// - 名前は `pipe-<Bot のプロセス番号>-<通し番号>`
	///
	/// # 戻り値
	/// 子のディレクトリ。捨てると使用中の印を外し、ディレクトリを消す
	///
	/// # エラー
	/// 根や子のディレクトリを作れない場合
	///
	/// # 例
	/// `let work = dirs.acquire()?;`
	pub fn acquire(&self) -> IoResult<PipeWorkDir> {
		self.sweep();
		fs::create_dir_all(&self.root)?;
		let number = self.shared.next.fetch_add(1, Ordering::Relaxed);
		let name = format!("{DIR_PREFIX}{}-{number}", std::process::id());
		let path = self.root.join(&name);
		fs::create_dir(&path)?;
		self.active().insert(name.clone());
		Ok(PipeWorkDir {
			path,
			name,
			shared: Arc::clone(&self.shared),
		})
	}

	/// 使用中でない子のディレクトリを消す。消せないものは飛ばす。
	///
	/// - 根が無ければ何もしない
	/// - 接頭辞 `pipe-` のディレクトリだけを対象にする
	fn sweep(&self) {
		let Ok(entries) = fs::read_dir(&self.root) else {
			return;
		};
		for entry in entries.flatten() {
			let Ok(name) = entry.file_name().into_string() else {
				continue;
			};
			if !name.starts_with(DIR_PREFIX) || !entry.path().is_dir() {
				continue;
			}
			if self.active().contains(&name) {
				continue;
			}
			if let Err(error) = fs::remove_dir_all(entry.path()) {
				tracing::debug!(dir = %entry.path().display(), %error, "yt-dlp の作業ディレクトリをまだ消せません");
			}
		}
	}

	/// 使用中の印を取る。毒された錠も中身を使う (集合の操作は途中で壊れない)。
	fn active(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
		self.shared
			.active
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
	}
}

/// 1 つの子の作業ディレクトリ。捨てると使用中の印を外し、ディレクトリを消す。
#[derive(Debug)]
pub struct PipeWorkDir {
	path: PathBuf,
	name: String,
	shared: Arc<Shared>,
}

impl PipeWorkDir {
	/// ディレクトリのパスを返す。
	///
	/// # 例
	/// `command.current_dir(work.path());`
	pub fn path(&self) -> &Path {
		&self.path
	}
}

impl Drop for PipeWorkDir {
	/// 使用中の印を外し、ディレクトリを消す。
	///
	/// - 子がまだ終わっていなければ消せない。そのときは次の片付けに任せる
	fn drop(&mut self) {
		self.shared
			.active
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.remove(&self.name);
		if let Err(error) = fs::remove_dir_all(&self.path) {
			tracing::debug!(dir = %self.path.display(), %error, "yt-dlp の作業ディレクトリを後で消します");
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn acquire_creates_and_drop_removes() {
		let temp = tempfile::tempdir().unwrap();
		let dirs = PipeWorkDirs::new(temp.path().join("work"));
		let work = dirs.acquire().unwrap();
		let path = work.path().to_path_buf();
		fs::write(path.join("--Frag5"), b"x").unwrap();
		assert!(path.is_dir());
		drop(work);
		assert!(!path.exists());
	}

	#[test]
	fn sweep_keeps_active_and_removes_stale() {
		let temp = tempfile::tempdir().unwrap();
		let root = temp.path().join("work");
		let dirs = PipeWorkDirs::new(root.clone());
		dirs.prepare().unwrap();
		let stale = root.join("pipe-1-0");
		fs::create_dir(&stale).unwrap();
		fs::write(stale.join("--Frag1"), b"x").unwrap();
		let other = root.join("keep-me");
		fs::create_dir(&other).unwrap();
		let first = dirs.acquire().unwrap();
		assert!(!stale.exists(), "使用中でない子のディレクトリは消える");
		assert!(other.exists(), "接頭辞の違うものは残る");
		// 複製 (更新で PipeSpec を複製したとき) の片付けも、使用中のディレクトリを消さない
		let second = dirs.clone().acquire().unwrap();
		assert!(first.path().is_dir());
		assert!(second.path().is_dir());
		assert_ne!(first.path(), second.path());
	}

	#[test]
	fn prepare_removes_leftovers_of_previous_run() {
		let temp = tempfile::tempdir().unwrap();
		let root = temp.path().join("work");
		fs::create_dir_all(root.join("pipe-99-3")).unwrap();
		fs::write(root.join("pipe-99-3").join("--Frag2"), b"x").unwrap();
		PipeWorkDirs::new(root.clone()).prepare().unwrap();
		assert!(root.is_dir());
		assert!(!root.join("pipe-99-3").exists());
	}
}

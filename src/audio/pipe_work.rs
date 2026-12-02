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
use std::io::{ErrorKind, Result as IoResult};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// 子ごとのディレクトリの名前の接頭辞。根の下で `pipe-<数字>-<数字>` のディレクトリだけを片付ける。
const DIR_PREFIX: &str = "pipe-";
/// 同じ名前のディレクトリが消せずに残っていたときに、番号を変えて作り直す回数の上限。
const CREATE_ATTEMPTS: u32 = 8;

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
	/// # 戻り値
	/// 子ごとのディレクトリを置く根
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
		let active = self.active();
		self.sweep(&active);
		Ok(())
	}

	/// 子のディレクトリを作り、使用中にする。
	///
	/// - 先に、使用中でない子のディレクトリを消す
	/// - 名前は `pipe-<Bot のプロセス番号>-<通し番号>`。同じ名前が消せずに残っていれば、次の番号で
	///   `CREATE_ATTEMPTS` 回まで試す
	/// - 片付けと作成と使用中の印は 1 つの錠の中で行う (別の子の片付けが、作ったばかりのディレクトリを消さないように)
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
		let mut active = self.active();
		self.sweep(&active);
		fs::create_dir_all(&self.root)?;
		let mut attempt = 0;
		loop {
			let number = self.shared.next.fetch_add(1, Ordering::Relaxed);
			let name = format!("{DIR_PREFIX}{}-{number}", std::process::id());
			let path = self.root.join(&name);
			match fs::create_dir(&path) {
				Ok(()) => {
					active.insert(name.clone());
					return Ok(PipeWorkDir {
						path,
						name,
						shared: Arc::clone(&self.shared),
					});
				}
				Err(error)
					if error.kind() == ErrorKind::AlreadyExists
						&& attempt + 1 < CREATE_ATTEMPTS =>
				{
					attempt += 1;
				}
				Err(error) => return Err(error),
			}
		}
	}

	/// 使用中でない子のディレクトリを消す。消せないものは飛ばす。
	///
	/// - 根が無ければ何もしない
	/// - 名前が `pipe-<数字>-<数字>` のディレクトリだけを対象にする。リンクはたどらない
	///   (`remove_dir_all` はリンクそのものを消し、行き先は消さない)
	///
	/// # 引数
	/// - `active`: 使用中の印 (錠を取った状態で渡す)
	///
	/// # 例
	/// `let active = self.active(); self.sweep(&active);`
	fn sweep(&self, active: &HashSet<String>) {
		let Ok(entries) = fs::read_dir(&self.root) else {
			return;
		};
		for entry in entries.flatten() {
			let Ok(name) = entry.file_name().into_string() else {
				continue;
			};
			let is_dir = entry.file_type().is_ok_and(|kind| kind.is_dir());
			if !is_dir || !is_child_dir_name(&name) || active.contains(&name) {
				continue;
			}
			if let Err(error) = fs::remove_dir_all(entry.path()) {
				tracing::debug!(dir = %entry.path().display(), %error, "yt-dlp の作業ディレクトリをまだ消せません");
			}
		}
	}

	/// 使用中の印の錠を取る。毒された錠も中身を使う (集合の操作は途中で壊れない)。
	///
	/// # 戻り値
	/// 使用中のディレクトリの名前の集合の錠
	///
	/// # 例
	/// `let active = self.active();`
	fn active(&self) -> MutexGuard<'_, HashSet<String>> {
		self.shared
			.active
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
	}
}

/// 子のディレクトリの名前 (`pipe-<数字>-<数字>`) か。
///
/// # 引数
/// - `name`: ディレクトリの名前
///
/// # 戻り値
/// 子のディレクトリの名前なら true
///
/// # 例
/// `assert!(is_child_dir_name("pipe-123-4"));`
fn is_child_dir_name(name: &str) -> bool {
	let Some(rest) = name.strip_prefix(DIR_PREFIX) else {
		return false;
	};
	let mut parts = rest.split('-');
	let digits = |part: Option<&str>| {
		part.is_some_and(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
	};
	digits(parts.next()) && digits(parts.next()) && parts.next().is_none()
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
	/// 使用中の印を外し、ディレクトリを消す (できる範囲で)。
	///
	/// - 子 (venv のランチャーの先の python を含む) がまだ終わっていなければ消せない。そのときは次の片付けに任せる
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
		let similar = root.join("pipe-notes");
		fs::create_dir(&similar).unwrap();
		let first = dirs.acquire().unwrap();
		assert!(!stale.exists(), "使用中でない子のディレクトリは消える");
		assert!(other.exists(), "接頭辞の違うものは残る");
		assert!(similar.exists(), "形の違う名前のものは残る");
		// 複製 (更新で PipeSpec を複製したとき) の片付けも、使用中のディレクトリを消さない
		let second = dirs.clone().acquire().unwrap();
		assert!(first.path().is_dir());
		assert!(second.path().is_dir());
		assert_ne!(first.path(), second.path());
	}

	#[test]
	fn child_dir_name_pattern() {
		assert!(is_child_dir_name("pipe-123-4"));
		assert!(!is_child_dir_name("pipe-"));
		assert!(!is_child_dir_name("pipe-1"));
		assert!(!is_child_dir_name("pipe-1-2-3"));
		assert!(!is_child_dir_name("pipe-a-1"));
		assert!(!is_child_dir_name("pipe-notes"));
		assert!(!is_child_dir_name("other-1-2"));
	}

	#[test]
	fn acquire_skips_leftover_with_same_name() {
		let temp = tempfile::tempdir().unwrap();
		let root = temp.path().join("work");
		let dirs = PipeWorkDirs::new(root.clone());
		// 次に使う名前のディレクトリを、片付けの対象にならない形 (ファイル) で塞ぐ
		fs::create_dir_all(&root).unwrap();
		let taken = root.join(format!("{DIR_PREFIX}{}-0", std::process::id()));
		fs::write(&taken, b"x").unwrap();
		let work = dirs.acquire().unwrap();
		assert_ne!(work.path(), taken.as_path());
		assert!(work.path().is_dir());
	}

	#[test]
	fn concurrent_acquire_keeps_every_new_dir() {
		let temp = tempfile::tempdir().unwrap();
		let dirs = PipeWorkDirs::new(temp.path().join("work"));
		let handles: Vec<_> = (0..8)
			.map(|_| {
				let dirs = dirs.clone();
				std::thread::spawn(move || {
					(0..20).map(|_| dirs.acquire().unwrap()).collect::<Vec<_>>()
				})
			})
			.collect();
		let works: Vec<PipeWorkDir> = handles
			.into_iter()
			.flat_map(|handle| handle.join().unwrap())
			.collect();
		for work in &works {
			assert!(
				work.path().is_dir(),
				"作ったばかりのディレクトリが別の片付けで消えた"
			);
		}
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

//! 子プロセスを止めた状態で起動し、Job に入れてから動かし始める。
//! - 起動の直後に Job へ入れても、入れるまでの間に子が孫を起動すると、孫は Job の外に出る
//!   (uv の venv の python.exe はランチャーで、本体の python を別のプロセスとして起動する)。
//!   止めた状態で起動すれば、Job に入れるまで子は何もしない
//! - 標準の起動処理は主スレッドのハンドルを返さないため、子のスレッドを列挙して再開する
//!
//! 呼び出し方:
//! ```ignore
//! let child = command.creation_flags(flags | CREATE_SUSPENDED).spawn()?;
//! job.assign(&child)?;
//! suspended::resume_process(pid)?;
//! ```

use std::io;

use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
	CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
};
use windows_sys::Win32::System::Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME};

/// 子プロセスを止めた状態で起動するフラグ (Win32 の `CREATE_SUSPENDED`)。
///
/// - `std::os::windows::process::CommandExt::creation_flags` に、ほかのフラグと合わせて渡す
pub const CREATE_SUSPENDED: u32 = 0x0000_0004;

/// `ResumeThread` が失敗を表す戻り値。
const RESUME_FAILED: u32 = u32::MAX;

/// 閉じるハンドル。破棄で `CloseHandle` する。
struct OwnedHandle(HANDLE);

impl Drop for OwnedHandle {
	/// ハンドルを閉じる。失敗は無視する (閉じられないハンドルにできることは無い)。
	fn drop(&mut self) {
		// SAFETY: self.0 はこの型が持つ、開いた有効なハンドル
		unsafe {
			CloseHandle(self.0);
		}
	}
}

/// 止めた状態で起動したプロセスのスレッドを、すべて再開する。
///
/// - `CREATE_SUSPENDED` で起動した直後は主スレッドだけがある
/// - 1 つも再開できなければエラー (呼び出し側は子を止めて片付けること)
///
/// # 引数
/// - `pid`: 対象のプロセスの番号
///
/// # 戻り値
/// 再開したスレッドの数
///
/// # エラー
/// スレッドを列挙できない、対象のスレッドが無い、再開できない場合
///
/// # 例
/// `suspended::resume_process(child.id())?;`
pub fn resume_process(pid: u32) -> io::Result<usize> {
	// SAFETY: 引数は定数とプロセス番号 0 (全スレッド)。戻り値は検査してから使う
	let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
	if snapshot == INVALID_HANDLE_VALUE {
		return Err(io::Error::last_os_error());
	}
	let snapshot = OwnedHandle(snapshot);
	let mut entry = THREADENTRY32 {
		dwSize: std::mem::size_of::<THREADENTRY32>() as u32,
		..zeroed_entry()
	};
	let mut resumed = 0;
	let mut first_error: Option<io::Error> = None;
	// SAFETY: snapshot は有効なハンドル。entry は大きさを設定した THREADENTRY32
	let mut more = unsafe { Thread32First(snapshot.0, &mut entry) } != 0;
	while more {
		if entry.th32OwnerProcessID == pid {
			match resume_thread(entry.th32ThreadID) {
				Ok(()) => resumed += 1,
				Err(error) => {
					first_error.get_or_insert(error);
				}
			}
		}
		// SAFETY: 上と同じ
		more = unsafe { Thread32Next(snapshot.0, &mut entry) } != 0;
	}
	match (resumed, first_error) {
		(0, Some(error)) => Err(error),
		(0, None) => Err(io::Error::other(format!(
			"プロセス {pid} のスレッドが見つかりません"
		))),
		(count, _) => Ok(count),
	}
}

/// 1 つのスレッドを再開する。
///
/// # 引数
/// - `thread_id`: スレッドの番号
///
/// # エラー
/// 開けない、または再開できない場合
///
/// # 例
/// `resume_thread(entry.th32ThreadID)?;`
fn resume_thread(thread_id: u32) -> io::Result<()> {
	// SAFETY: 引数は定数とスレッドの番号。戻り値は検査してから使う
	let handle = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, thread_id) };
	if handle.is_null() {
		return Err(io::Error::last_os_error());
	}
	let handle = OwnedHandle(handle);
	// SAFETY: handle は THREAD_SUSPEND_RESUME で開いた有効なハンドル
	if unsafe { ResumeThread(handle.0) } == RESUME_FAILED {
		return Err(io::Error::last_os_error());
	}
	Ok(())
}

/// 0 で埋めた `THREADENTRY32` を返す (大きさは呼び出し側で設定する)。
///
/// # 例
/// `let entry = THREADENTRY32 { dwSize: size, ..zeroed_entry() };`
fn zeroed_entry() -> THREADENTRY32 {
	// SAFETY: THREADENTRY32 は整数だけの C の構造体で、すべて 0 は有効な値
	unsafe { std::mem::zeroed() }
}

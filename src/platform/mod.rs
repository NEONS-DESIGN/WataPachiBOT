//! OS 固有の処理。
//! - 子プロセスの起動のフラグと、Win32 の API に渡す文字列の変換は、ここの共通の定義を使う

pub mod job;
pub mod priority;
pub mod service;
pub mod single_instance;
pub mod stop_request;
pub mod suspended;

use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};

/// 子プロセスにコンソールを持たせない起動のフラグ (Win32 の `CREATE_NO_WINDOW`)。
///
/// - 窓を出さず、Bot のコンソールの Ctrl+C も子へ直接届かない (Bot が順に止める前に子が先に終わらないように)
/// - `std::os::windows::process::CommandExt::creation_flags` に渡す
pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// 文字列を、末尾に 0 を足した UTF-16 の列にする (Win32 の API の `PCWSTR` に渡す形)。
///
/// # 引数
/// - `text`: 変換する文字列
///
/// # 戻り値
/// 末尾に 0 を足した UTF-16 の列
///
/// # 例
/// `let wide = to_wide_nul("Local\\Example");`
pub fn to_wide_nul(text: &str) -> Vec<u16> {
	text.encode_utf16().chain(std::iter::once(0)).collect()
}

/// 破棄で 1 度だけ閉じる、Win32 のハンドル。
///
/// - `CloseHandle` で閉じるハンドル (イベント、スレッド、スナップショットなど) だけを入れる
///
/// # 例
/// `let event = OwnedHandle(handle);`
#[derive(Debug)]
pub(crate) struct OwnedHandle(pub(crate) HANDLE);

// SAFETY: カーネルのハンドルはプロセス全体で有効で、どのスレッドから使っても閉じてもよい
unsafe impl Send for OwnedHandle {}
unsafe impl Sync for OwnedHandle {}

impl Drop for OwnedHandle {
	/// ハンドルを閉じる。失敗は無視する (閉じられないハンドルにできることは無い)。
	fn drop(&mut self) {
		// SAFETY: self.0 は作成・複製・開く操作で得た有効なハンドルで、ここで 1 度だけ閉じる
		unsafe { CloseHandle(self.0) };
	}
}

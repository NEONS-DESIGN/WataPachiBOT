"""
ワーカーの CPU の優先度クラス。
- Bot はワーカーを設定の優先度クラスで起動し、同じ値を環境変数 PRIORITY_ENV でも渡す
- uv の venv の python.exe はランチャーで、本体の python を別のプロセスとして起動する。
	Windows では NORMAL より上のクラスは子へ自動では引き継がれないため、本体が起動の最初に自分のクラスを変える
	(apply_priority_from_env)
- 常駐の Deno は、ワーカーと同じクラスの起動のフラグで起動する (child_priority_flags)
- Windows 以外では何もしない
"""
import os
import sys

# Bot が優先度クラスを渡す環境変数の名前。値は Win32 の優先度クラスの 10 進数
PRIORITY_ENV = "WATAPACHI_PRIORITY_CLASS"
# 受け付ける優先度クラス (Windows の NORMAL、ABOVE_NORMAL、HIGH)。REALTIME と NORMAL より下は受けない
ACCEPTED_PRIORITY_CLASSES: frozenset[int] = frozenset((0x00000020, 0x00008000, 0x00000080))
# 子 (常駐の Deno) に引き継がせる優先度クラス (Windows の ABOVE_NORMAL と HIGH)。
# NORMAL より上のクラスは子へ自動では引き継がれないため、起動のフラグで指定する
INHERITED_PRIORITY_CLASSES: frozenset[int] = frozenset((0x00008000, 0x00000080))


def _kernel32():
	"""
	優先度クラスの読み書きに使う kernel32 を、引数と戻り値の型を付けて返す。

	Returns:
		ctypes の WinDLL
	Raises:
		OSError: kernel32 を読み込めない場合
	Example:
		kernel32 = _kernel32()
	"""
	import ctypes

	kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
	kernel32.GetCurrentProcess.restype = ctypes.c_void_p
	kernel32.GetPriorityClass.argtypes = (ctypes.c_void_p,)
	kernel32.GetPriorityClass.restype = ctypes.c_uint32
	kernel32.SetPriorityClass.argtypes = (ctypes.c_void_p, ctypes.c_uint32)
	kernel32.SetPriorityClass.restype = ctypes.c_int
	return kernel32


def apply_priority_from_env() -> int | None:
	"""
	環境変数 PRIORITY_ENV の優先度クラスを、自分のプロセスに当てる。
	- 変数が無い、数でない、受け付けない値、Windows 以外のときは何もしない
	- 変えられなかったときは標準エラーに書いて続ける (標準出力はプロトコル専用)

	Returns:
		当てたクラス。何もしなかったら None
	Raises:
		なし
	Example:
		apply_priority_from_env()  # main の最初に呼ぶ
	"""
	if sys.platform != "win32":
		return None
	text = os.environ.get(PRIORITY_ENV, "").strip()
	try:
		priority_class = int(text)
	except ValueError:
		return None
	if priority_class not in ACCEPTED_PRIORITY_CLASSES:
		return None
	try:
		kernel32 = _kernel32()
		if not kernel32.SetPriorityClass(kernel32.GetCurrentProcess(), priority_class):
			print(f"[priority] 優先度クラスを変えられません: {priority_class}", file=sys.stderr)
			return None
	except (OSError, AttributeError) as error:
		print(f"[priority] 優先度クラスを変えられません: {error}", file=sys.stderr)
		return None
	return priority_class


def child_priority_flags() -> int:
	"""
	自分の優先度クラスが NORMAL より上なら、そのクラスを子の起動のフラグとして返す。
	- 常駐の Deno をワーカーと同じクラスで起動するために使う
	- Windows 以外と、クラスを読めないときは 0 (指定しない)

	Returns:
		subprocess.Popen の creationflags に渡す値
	Raises:
		なし
	Example:
		Popen(command, creationflags=child_priority_flags())
	"""
	if sys.platform != "win32":
		return 0
	try:
		kernel32 = _kernel32()
		priority_class = int(kernel32.GetPriorityClass(kernel32.GetCurrentProcess()))
	except (OSError, AttributeError):
		return 0
	return priority_class if priority_class in INHERITED_PRIORITY_CLASSES else 0

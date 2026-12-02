"""
ワーカーの優先度クラス (process_priority) の試験。
- 自分のプロセスのクラスを変える試験は Windows だけで行い、終わったら元に戻す
"""
import subprocess
import sys

import pytest

import process_priority


@pytest.fixture
def restore_priority():
	"""
	試験の後に自分のプロセスの優先度クラスを元に戻す。

	Returns:
		kernel32 (process_priority._kernel32 の戻り値)
	Example:
		def test_x(restore_priority): ...
	"""
	kernel32 = process_priority._kernel32()
	process = kernel32.GetCurrentProcess()
	before = kernel32.GetPriorityClass(process)
	yield kernel32
	kernel32.SetPriorityClass(process, before)


def test_child_priority_flags_is_zero_at_normal() -> None:
	"""NORMAL のワーカーは常駐の Deno の優先度を指定しない"""
	assert process_priority.child_priority_flags() == 0


@pytest.mark.skipif(sys.platform != "win32", reason="Windows の優先度クラスの試験")
def test_child_priority_flags_follows_raised_class(restore_priority) -> None:
	"""ワーカーが ABOVE_NORMAL なら、常駐の Deno も ABOVE_NORMAL で起動する"""
	kernel32 = restore_priority
	assert kernel32.SetPriorityClass(kernel32.GetCurrentProcess(), subprocess.ABOVE_NORMAL_PRIORITY_CLASS)
	assert process_priority.child_priority_flags() == subprocess.ABOVE_NORMAL_PRIORITY_CLASS


@pytest.mark.skipif(sys.platform != "win32", reason="Windows の優先度クラスの試験")
def test_apply_priority_from_env_sets_own_class(monkeypatch, restore_priority) -> None:
	"""環境変数の優先度クラスを自分に当て、常駐の Deno もそのクラスで起動する形になる"""
	kernel32 = restore_priority
	monkeypatch.setenv(process_priority.PRIORITY_ENV, str(subprocess.ABOVE_NORMAL_PRIORITY_CLASS))
	assert process_priority.apply_priority_from_env() == subprocess.ABOVE_NORMAL_PRIORITY_CLASS
	assert kernel32.GetPriorityClass(kernel32.GetCurrentProcess()) == subprocess.ABOVE_NORMAL_PRIORITY_CLASS
	assert process_priority.child_priority_flags() == subprocess.ABOVE_NORMAL_PRIORITY_CLASS


@pytest.mark.parametrize("value", ["", "abc", "256", str(0x00000040), str(0x00000100)])
def test_apply_priority_from_env_ignores_unaccepted_values(monkeypatch, value) -> None:
	"""数でない値と、REALTIME・IDLE などの受け付けないクラスは当てない"""
	monkeypatch.setenv(process_priority.PRIORITY_ENV, value)
	assert process_priority.apply_priority_from_env() is None


def test_apply_priority_from_env_without_variable(monkeypatch) -> None:
	"""環境変数が無ければ何もしない"""
	monkeypatch.delenv(process_priority.PRIORITY_ENV, raising=False)
	assert process_priority.apply_priority_from_env() is None

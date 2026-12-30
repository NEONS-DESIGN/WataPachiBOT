"""
tools/start.ps1 の、終了コードごとの起動し直しの試験。

- 決めた終了コードを順に返す偽の exe を .NET Framework の csc で作り、写した start.ps1 に起動させる
- 異常終了 (1 など) の後の待ちは 10 秒からのため、ここでは待ちの無い終了コードだけを確かめる

実行例 (リポジトリの直下から):
	worker\\.venv\\Scripts\\python.exe -m pytest tools\\tests\\test_start.py -p no:cacheprovider -q
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

START_SCRIPT = Path(__file__).resolve().parent.parent / "start.ps1"
CSC = Path(os.environ.get("WINDIR", r"C:\Windows")) / "Microsoft.NET" / "Framework64" / "v4.0.30319" / "csc.exe"
# 起動し直しに 10 秒以上待つ異常終了と見分けるための上限 (秒)
RUN_LIMIT_SECONDS = 60

FAKE_BOT = r"""
using System;
using System.IO;
class Program {
	static int Main() {
		string dir = Directory.GetCurrentDirectory();
		string log = Path.Combine(dir, "runs.txt");
		int count = File.Exists(log) ? File.ReadAllLines(log).Length : 0;
		File.AppendAllText(log, (Environment.GetEnvironmentVariable("WATAPACHI_SUPERVISED") ?? "-") + "\n");
		return int.Parse(File.ReadAllLines(Path.Combine(dir, "codes.txt"))[count]);
	}
}
"""


@pytest.fixture(scope="module")
def fake_bot(tmp_path_factory: pytest.TempPathFactory) -> Path:
	"""
	決めた終了コードを順に返す偽の exe を作る。

	Args:
		tmp_path_factory: 一時ディレクトリの用意役。

	Returns:
		作った exe のパス。
	"""
	if not CSC.exists():
		pytest.skip("csc.exe がありません")
	work = tmp_path_factory.mktemp("fake-bot")
	source = work / "fake.cs"
	source.write_text(FAKE_BOT, encoding="utf-8")
	exe = work / "watapachi-bot.exe"
	subprocess.run([str(CSC), "/nologo", f"/out:{exe}", str(source)], check=True, capture_output=True)
	return exe


@pytest.mark.parametrize(
	("codes", "runs"),
	[
		([4, 4, 0], 3),
		([4, 3], 2),
		([0], 1),
		([3], 1),
	],
)
def test_exit_code_decides_restart(fake_bot: Path, tmp_path: Path, codes: list[int], runs: int) -> None:
	"""
	4 は待たずに起動し直し、0 と 3 は終わること。起動スクリプトの下で動いていることを Bot に伝えること。

	Args:
		fake_bot: 偽の exe。
		tmp_path: 一時ディレクトリ。
		codes: 偽の exe が順に返す終了コード。
		runs: 起動される回数。
	"""
	(tmp_path / "tools").mkdir()
	(tmp_path / "bin").mkdir()
	shutil.copy(START_SCRIPT, tmp_path / "tools" / "start.ps1")
	shutil.copy(fake_bot, tmp_path / "bin" / "watapachi-bot.exe")
	(tmp_path / "codes.txt").write_text("\n".join(map(str, codes)), encoding="utf-8")
	shell = shutil.which("pwsh") or "powershell"
	subprocess.run(
		[shell, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(tmp_path / "tools" / "start.ps1")],
		check=True,
		capture_output=True,
		timeout=RUN_LIMIT_SECONDS,
	)
	assert (tmp_path / "runs.txt").read_text(encoding="utf-8").splitlines() == ["1"] * runs


def test_supervised_mark_does_not_stay_in_the_session(fake_bot: Path, tmp_path: Path) -> None:
	"""
	開いたままの PowerShell から直に実行しても、終わった後に環境変数が残らないこと。

	残ると、その窓で直に起動した Bot が、起動し直す者が居ないのに画面からの再起動を受け付ける。

	Args:
		fake_bot: 偽の exe。
		tmp_path: 一時ディレクトリ。
	"""
	(tmp_path / "tools").mkdir()
	(tmp_path / "bin").mkdir()
	shutil.copy(START_SCRIPT, tmp_path / "tools" / "start.ps1")
	shutil.copy(fake_bot, tmp_path / "bin" / "watapachi-bot.exe")
	(tmp_path / "codes.txt").write_text("0", encoding="utf-8")
	shell = shutil.which("pwsh") or "powershell"
	script = tmp_path / "tools" / "start.ps1"
	result = subprocess.run(
		[
			shell,
			"-NoProfile",
			"-ExecutionPolicy",
			"Bypass",
			"-Command",
			f"& '{script}'; \"mark=[$env:WATAPACHI_SUPERVISED]\"",
		],
		check=True,
		capture_output=True,
		text=True,
		errors="replace",
		timeout=RUN_LIMIT_SECONDS,
	)
	assert (tmp_path / "runs.txt").read_text(encoding="utf-8").splitlines() == ["1"]
	assert "mark=[]" in result.stdout

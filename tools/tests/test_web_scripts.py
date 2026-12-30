"""
管理画面の導入のスクリプトのうち、PC の設定を変えずに確かめられる部分の試験。

- 構文の誤りが無いこと (PowerShell の構文解析に通す)
- web-firewall.ps1 が config.toml の [web] の listen だけを読むこと
- 規則の追加と証明書の登録は、管理者の権限と利用者の操作を要するため対象にしない

実行例 (リポジトリの直下から):
	worker\\.venv\\Scripts\\python.exe -m pytest tools\\tests\\test_web_scripts.py -p no:cacheprovider -q
"""

import shutil
import subprocess
from pathlib import Path

import pytest

TOOLS = Path(__file__).resolve().parent.parent
SHELL = shutil.which("pwsh") or "powershell"


def _run(command: str) -> str:
	"""
	PowerShell の 1 行を実行し、標準出力を返す。

	Args:
		command: 実行する内容。

	Returns:
		前後の空白を除いた標準出力。
	"""
	result = subprocess.run(
		[SHELL, "-NoProfile", "-Command", command], check=True, capture_output=True, text=True, timeout=60
	)
	return result.stdout.strip()


@pytest.mark.parametrize("name", ["web-firewall.ps1", "web-trust.ps1", "start.ps1"])
def test_script_has_no_syntax_error(name: str) -> None:
	"""
	構文の誤りが無いこと。

	Args:
		name: スクリプトの名前。
	"""
	path = TOOLS / name
	count = _run(
		"$errors = $null; [void][System.Management.Automation.Language.Parser]::ParseFile("
		f"'{path}', [ref]$null, [ref]$errors); $errors.Count"
	)
	assert count == "0"


def test_firewall_reads_only_the_web_section(tmp_path: Path) -> None:
	"""
	ほかの節の listen と、コメントの行を読まないこと。

	Args:
		tmp_path: 一時ディレクトリ。
	"""
	config = tmp_path / "config.toml"
	config.write_text(
		'[bot]\nlisten = "10.0.0.1:1"\n[web]  # 画面\n# listen = "10.0.0.2:2"\n'
		'listen = "192.168.0.10:8443"  # アドレス\n[x]\nlisten = "10.0.0.3:3"\n',
		encoding="utf-8",
	)
	# スクリプトの本体を動かさず、関数の定義だけを取り出して呼ぶ
	found = _run(
		"$ast = [System.Management.Automation.Language.Parser]::ParseFile("
		f"'{TOOLS / 'web-firewall.ps1'}', [ref]$null, [ref]$null); "
		"$f = $ast.Find({ $args[0].Name -eq 'Get-WebListen' }, $true); "
		"Invoke-Expression $f.Extent.Text; "
		f"$l = Get-WebListen -Path '{config}'; \"$($l.Address) $($l.Port)\""
	)
	assert found == "192.168.0.10 8443"

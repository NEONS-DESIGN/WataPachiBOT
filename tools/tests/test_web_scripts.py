"""
管理画面の導入のスクリプトのうち、PC の設定を変えずに確かめられる部分の試験。

- 構文の誤りが無いこと (PowerShell の構文解析に通す)
- web-firewall.ps1 が config.toml の [web] の listen だけを読むこと
- web-firewall.ps1 が、新しい規則を作れるまで今の規則を消さないこと (規則のコマンドは偽物に差し替える)
- 実際の規則の追加と証明書の登録は、管理者の権限と利用者の操作を要するため対象にしない

実行例 (リポジトリの直下から):
	worker\\.venv\\Scripts\\python.exe -m pytest tools\\tests\\test_web_scripts.py -p no:cacheprovider -q
"""

import os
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


# ファイアウォールのコマンドの代わり。関数はコマンドレットより先に選ばれるため、PC の規則には触れない
FIREWALL_STUBS = r"""
function Get-NetFirewallRule { [pscustomobject]@{ Name = 'old' } }
function Remove-NetFirewallRule { process { Add-Content -LiteralPath $env:CALLS -Value 'remove' } }
function New-NetFirewallRule {
	Add-Content -LiteralPath $env:CALLS -Value 'new'
	if ($env:FAIL_NEW) { throw 'denied' }
}
function Get-NetFirewallApplicationFilter { }
function Get-NetFirewallAddressFilter { }
function Get-NetConnectionProfile { }
"""


@pytest.mark.parametrize(
	("listen", "option", "fail_new", "calls"),
	[
		('listen = "192.168.0.10:8443"', "", False, ["new", "remove"]),
		("listen = '192.168.0.10:8443'", "", False, ["new", "remove"]),
		("", "", False, []),
		('listen = "192.168.0.10:8443"', "", True, ["new"]),
		("", "-Remove", False, ["remove"]),
	],
)
def test_firewall_keeps_the_old_rule_until_the_new_one_exists(
	tmp_path: Path, listen: str, option: str, fail_new: bool, calls: list[str]
) -> None:
	"""
	設定を読めない、新しい規則を作れないときに、今の規則を消さないこと。

	Args:
		tmp_path: 一時ディレクトリ。
		listen: [web] の節に書く行。
		option: スクリプトに渡す指定。
		fail_new: 規則を作るのを失敗させるか。
		calls: 呼ばれるはずの、規則を変える処理の並び。
	"""
	(tmp_path / "tools").mkdir()
	script = tmp_path / "tools" / "web-firewall.ps1"
	shutil.copy(TOOLS / "web-firewall.ps1", script)
	(tmp_path / "config.toml").write_text(f"[web]\n{listen}\n", encoding="utf-8")
	log = tmp_path / "calls.txt"
	env = {**os.environ, "CALLS": str(log), "FAIL_NEW": "1" if fail_new else ""}
	subprocess.run(
		[SHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", f"{FIREWALL_STUBS}\n& '{script}' {option}"],
		capture_output=True,
		env=env,
		timeout=60,
	)
	found = log.read_text(encoding="utf-8").split() if log.exists() else []
	assert found == calls

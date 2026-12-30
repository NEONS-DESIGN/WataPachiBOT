# 管理画面のための Windows ファイアウォールの規則を足す、または外す。
# - 足す規則: config.toml の [web] の listen のポートへの TCP の受信を、同じサブネットからだけ許す
# - このスクリプトが前に足した規則は、新しい規則を作れてから外す (設定を読めない、作れないときは前の規則が残る)
# - ほかの規則は変えない。Bot の exe に範囲の広い許可が既にあれば知らせる
#   (Windows の確認の窓で「許可」を押すと、すべての接続元からの許可が作られるため)
# - 管理者の端末で実行する。Bot を止める必要は無い
# 呼び出し方 (リポジトリの直下から):
#   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-firewall.ps1
#   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-firewall.ps1 -Remove
param(
	[switch]$Remove
)

$ErrorActionPreference = 'Stop'
# 足す規則の名前
$RuleName = 'WataPachiBOT Web'
# 接続を許す範囲 (同じサブネット)
$RemoteScope = 'LocalSubnet'
# 設定ファイルと実行ファイルの場所 (リポジトリの直下からの相対パス)
$ConfigRelativePath = 'config.toml'
$ExeRelativePath = 'bin\watapachi-bot.exe'

function Get-WebListen {
	<#
	.SYNOPSIS
	config.toml の [web] の節から listen のアドレスとポートを読む。値の引用符は " と ' のどちらでもよい。
	.PARAMETER Path
	config.toml のパス。
	.OUTPUTS
	Address と Port を持つオブジェクト。無ければ $null。
	.EXAMPLE
	(Get-WebListen -Path config.toml).Port
	#>
	param([string]$Path)
	$inWeb = $false
	foreach ($line in Get-Content -LiteralPath $Path -Encoding UTF8) {
		if ($line -match '^\s*\[([^\]]+)\]') {
			$inWeb = $Matches[1].Trim() -eq 'web'
		} elseif ($inWeb -and $line -match '^\s*listen\s*=\s*(["''])([0-9.]+):([0-9]+)\1') {
			return [pscustomobject]@{ Address = $Matches[2]; Port = [int]$Matches[3] }
		}
	}
	return $null
}

try {
	$root = Split-Path -Parent $PSScriptRoot
	$old = @(Get-NetFirewallRule -DisplayName $RuleName -ErrorAction SilentlyContinue)
	if ($Remove) {
		if ($old.Count) {
			$old | Remove-NetFirewallRule
		}
		Write-Host "規則 $RuleName を外しました。"
		exit 0
	}
	$listen = Get-WebListen -Path (Join-Path $root $ConfigRelativePath)
	if (-not $listen) {
		Write-Host "config.toml の [web] に listen がありません。" -ForegroundColor Red
		exit 1
	}
	New-NetFirewallRule -DisplayName $RuleName -Direction Inbound -Action Allow -Protocol TCP `
		-LocalAddress $listen.Address -LocalPort $listen.Port -RemoteAddress $RemoteScope -Profile Any | Out-Null
	if ($old.Count) {
		$old | Remove-NetFirewallRule
	}
	Write-Host "規則 $RuleName を足しました: $($listen.Address):$($listen.Port) (同じサブネットからだけ)"

	$exe = Join-Path $root $ExeRelativePath
	$wide = Get-NetFirewallApplicationFilter -Program $exe -ErrorAction SilentlyContinue |
		Get-NetFirewallRule |
		Where-Object { $_.Direction -eq 'Inbound' -and $_.Action -eq 'Allow' -and $_.Enabled -eq 'True' } |
		Where-Object { ($_ | Get-NetFirewallAddressFilter).RemoteAddress -contains 'Any' }
	if ($wide) {
		Write-Host "Bot の exe に、すべての接続元からの受信を許す規則があります。要らなければ外してください:" -ForegroundColor Yellow
		$wide | ForEach-Object { Write-Host "  $($_.DisplayName) ($($_.Name))" -ForegroundColor Yellow }
	}
	$public = Get-NetConnectionProfile | Where-Object { $_.NetworkCategory -eq 'Public' }
	if ($public) {
		Write-Host "ネットワーク $($public.Name -join ', ') の種類が「パブリック」です。家の LAN なら「プライベート」にすることを勧めます。" -ForegroundColor Yellow
	}
} catch {
	Write-Host "規則を変えられません (管理者の端末で実行してください): $_" -ForegroundColor Red
	exit 1
}

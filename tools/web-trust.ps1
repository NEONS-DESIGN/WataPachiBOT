# 管理画面の認証局の証明書を、この PC の今の利用者に信頼させる、または外す。
# - 画面を開く PC で実行する。登録先は「信頼されたルート証明機関」(今の利用者だけ)。管理者の権限は要らない
# - 登録の前に指紋を表示する。本番の PC で web-setup が出した指紋と同じことを確かめてから、Windows の確認の窓で「はい」を押す
# - この証明書は、決まった IP アドレスと名前にだけ使える。秘密鍵はどこにも残っていない
# 呼び出し方:
#   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-trust.ps1 -Certificate C:\path\ca.crt
#   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-trust.ps1 -Remove
param(
	# web-setup が作った ca.crt のパス
	[string]$Certificate,
	[switch]$Remove
)

$ErrorActionPreference = 'Stop'
# 登録先
$StorePath = 'Cert:\CurrentUser\Root'
# 認証局の名前の前置き (src/web/cert.rs の CA_NAME と同じ)
$SubjectPrefix = 'CN=WataPachiBOT Web ('

function Get-Sha256Fingerprint {
	<#
	.SYNOPSIS
	証明書の SHA-256 の指紋を AB:CD:... の形で返す。
	.PARAMETER Cert
	証明書。
	.EXAMPLE
	Get-Sha256Fingerprint -Cert $cert
	#>
	param([System.Security.Cryptography.X509Certificates.X509Certificate2]$Cert)
	$sha = [System.Security.Cryptography.SHA256]::Create()
	try {
		return [BitConverter]::ToString($sha.ComputeHash($Cert.RawData)).Replace('-', ':')
	} finally {
		$sha.Dispose()
	}
}

try {
	$old = @(Get-ChildItem $StorePath | Where-Object { $_.Subject.StartsWith($SubjectPrefix) })
	if ($Remove) {
		$old | ForEach-Object { Remove-Item -LiteralPath (Join-Path $StorePath $_.Thumbprint) }
		Write-Host "登録を $($old.Count) 件外しました。"
		exit 0
	}
	if (-not $Certificate) {
		Write-Host "-Certificate に ca.crt のパスを指定してください。" -ForegroundColor Red
		exit 1
	}
	$path = (Resolve-Path -LiteralPath $Certificate).Path
	$cert = [System.Security.Cryptography.X509Certificates.X509Certificate2]::new($path)
	if (-not $cert.Subject.StartsWith($SubjectPrefix)) {
		Write-Host "WataPachiBOT の管理画面の証明書ではありません: $($cert.Subject)" -ForegroundColor Red
		exit 1
	}
	Write-Host "名前: $($cert.Subject)"
	Write-Host "期限: $($cert.NotAfter.ToString('yyyy-MM-dd'))"
	Write-Host "指紋 (SHA-256): $(Get-Sha256Fingerprint -Cert $cert)"
	Write-Host "web-setup が表示した指紋と同じことを確かめてから、確認の窓で「はい」を押してください。" -ForegroundColor Yellow
	Import-Certificate -FilePath $path -CertStoreLocation $StorePath | Out-Null
	Write-Host "登録しました。ブラウザを開き直してください。"
	$stale = @($old | Where-Object { $_.Thumbprint -ne $cert.Thumbprint })
	if ($stale.Count) {
		Write-Host "前の証明書が $($stale.Count) 件残っています。使わなければ certmgr.msc で消してください。"
	}
} catch {
	Write-Host "登録を変えられません: $_" -ForegroundColor Red
	exit 1
}

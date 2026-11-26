[CmdletBinding()]
param(
    [string] $PackageDirectory = 'C:\Users\Junio\SouthGatesUE\WebPilot\Packaged\Wasm',
    [ValidateRange(1024, 65535)] [int] $Port = 41880,
    [switch] $NoAdmission
)

$ErrorActionPreference = 'Stop'
$entry = Join-Path $PackageDirectory 'index.html'
if (-not (Test-Path -LiteralPath $entry -PathType Leaf)) {
    throw "Shipping ещё не готов: нет $entry. Запустите стенд после завершения cook и упаковки."
}
$node = (Get-Command node.exe).Source
$receiptFolder = 'C:\Users\Junio\SouthGatesUE\Checks\UnrealWebPilot'
$receipt = Join-Path $receiptFolder "soty-operator-shipping-$Port.json"
$runner = Join-Path $PSScriptRoot 'south-gates-runtime-stand.mjs'
$previousPort = $env:SOTY_UNREAL_STAND_PORT
$previousAdmission = $env:SOTY_UNREAL_NO_ADMISSION
try {
    $env:SOTY_UNREAL_STAND_PORT = [string] $Port
    $env:SOTY_UNREAL_NO_ADMISSION = if ($NoAdmission) { '1' } else { '0' }
    & $node $runner '-' '-' $receipt '--package' (Resolve-Path -LiteralPath $PackageDirectory).Path
    if ($LASTEXITCODE -ne 0) { throw "Стенд завершился с кодом $LASTEXITCODE" }
} finally {
    $env:SOTY_UNREAL_STAND_PORT = $previousPort
    $env:SOTY_UNREAL_NO_ADMISSION = $previousAdmission
}

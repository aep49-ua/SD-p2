# PC 2: .\scripts\estacion.ps1 WS-01 ["Ubicacion"]        abre las ventanas de monitor y engine
#       .\scripts\estacion.ps1 WS-01 -Rol monitor|engine   arranca solo uno en esta ventana
param([Parameter(Mandatory = $true)][string]$Id, [string]$Ubicacion, [ValidateSet('', 'monitor', 'engine')][string]$Rol = '')
. "$PSScriptRoot\comun.ps1"
$Id = $Id.ToUpper()
if ($Id -notmatch '^WS-\d\d$') { Stop-Con 'uso: estacion.ps1 WS-01 ["Ubicacion"]' }
$ip = Get-IP
if (-not $Ubicacion) {
    $Ubicacion = @{ 'WS-01' = 'River Park'; 'WS-02' = 'Riverside Gardens'; 'WS-03' = 'Central Park'; 'WS-04' = 'North Roundabout' }[$Id]
    if (-not $Ubicacion) { $Ubicacion = "Zona $Id" }
}
$env:CENTRAL_HOST = $ip; $env:BROKER_HOST = $ip; $env:REGISTRY_URL = "https://${ip}:8443"
$env:WS_ID = $Id; $env:WS_UBICACION = $Ubicacion
$puerto = Get-Dato 'CENTRAL_PORT'
if ($puerto) { $env:CENTRAL_PORT = $puerto }
$puerto = Get-Dato 'BROKER_PORT'
if ($puerto) { $env:BROKER_PORT = $puerto }
$p = $Id.ToLower().Replace('-', '')
if (-not (Test-Path "$Raiz\certs\monitor-$Id.p12")) { Stop-Con "no esta certs\monitor-$Id.p12 (copia la carpeta despues de ejecutar aws; solo hay WS-01 a WS-20)" }
$dir = Join-Path $Raiz 'WM_WS'

Push-Location $dir
try {
    if ($Rol -eq 'monitor') { docker compose -p $p run --rm --use-aliases monitor; return }
    if ($Rol -eq 'engine') { docker compose -p $p run --rm engine; return }
    # quita restos de un arranque anterior de esta estacion y baja las imagenes nuevas
    $viejos = docker ps -aq --filter "label=com.docker.compose.project=$p"
    if ($viejos) { docker rm -f $viejos | Out-Null }
    docker compose pull -q
    if ($LASTEXITCODE -ne 0) { Write-Host 'AVISO: no se han podido actualizar las imagenes' -ForegroundColor Yellow }
}
finally { Pop-Location }

Start-Process powershell -WorkingDirectory $dir -ArgumentList '-NoExit', '-Command', "`$Host.UI.RawUI.WindowTitle='MONITOR $Id'; docker compose -p $p run --rm --use-aliases monitor"
Start-Sleep 5
Start-Process powershell -WorkingDirectory $dir -ArgumentList '-NoExit', '-Command', "`$Host.UI.RawUI.WindowTitle='ENGINE $Id'; docker compose -p $p run --rm engine"
Write-Host 'En la ventana MONITOR pulsa 1 para registrar la estacion.' -ForegroundColor Green

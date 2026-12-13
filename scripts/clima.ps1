# PC 1: .\scripts\clima.ps1
. "$PSScriptRoot\comun.ps1"
$ip = Get-IP
$env:API_URL = "http://${ip}:8081"
$env:API_KEY = Get-Dato 'API_KEY'
$env:OWM_API_KEY = Get-Dato 'OWM_API_KEY'
if (-not $env:API_KEY) { Stop-Con 'falta API_KEY en despliegue.env' }
if (-not $env:OWM_API_KEY) { Write-Host 'AVISO: falta OWM_API_KEY en despliegue.env; ponla con la opcion 4 del menu' -ForegroundColor Yellow }
$dir = Join-Path $Raiz 'WM_W'
New-Item -ItemType Directory -Force "$dir\data" | Out-Null
if (-not (Test-Path "$dir\data\cities.txt")) { [IO.File]::WriteAllLines("$dir\data\cities.txt", [string[]]('WS-01=Alicante,ES', 'WS-02=Elche,ES')) }
Push-Location $dir
try {
    docker compose pull -q
    if ($LASTEXITCODE -ne 0) { Write-Host 'AVISO: no se ha podido actualizar la imagen' -ForegroundColor Yellow }
    docker compose run --rm weather
}
finally { Pop-Location }

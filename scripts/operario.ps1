# PC 1: .\scripts\operario.ps1 [FO-01]
param([string]$Id = 'FO-01')
. "$PSScriptRoot\comun.ps1"
$ip = Get-IP
$kafka = Get-Dato 'BROKER_PORT'
if (-not $kafka) { $kafka = 9092 }
$red = Get-NetIPConfiguration | Where-Object { $_.IPv4DefaultGateway } | Select-Object -First 1
$miIp = 'desconocida'
if ($red) { $miIp = @($red.IPv4Address.IPAddress)[0] }
docker pull -q alejandropraats/wm-fo:latest | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host 'AVISO: no se ha podido actualizar la imagen' -ForegroundColor Yellow }
docker run -it --rm -e "FO_IP=$miIp" alejandropraats/wm-fo:latest $ip $kafka $Id.ToUpper()

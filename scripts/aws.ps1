# Despliega la parte Cloud en una instancia ya creada: .\scripts\aws.ps1 <IP> [labsuser.pem]
param([Parameter(Mandatory = $true)][string]$Destino, [string]$Clave)
. "$PSScriptRoot\comun.ps1"
if (-not $Clave) { $Clave = Join-Path $Raiz 'labsuser.pem' }
if (-not (Test-Path $Clave)) { Stop-Con "no encuentro la clave SSH $Clave (AWS Academy -> Download PEM)" }
$Clave = (Resolve-Path $Clave).Path
# ssh de Windows rechaza una clave que puedan leer otros usuarios
icacls $Clave /inheritance:r /grant:r "$($env:USERNAME):F" | Out-Null
$opc = @('-i', $Clave, '-o', 'StrictHostKeyChecking=accept-new', '-o', 'ConnectTimeout=10')

Write-Host "[1/4] Conectando con $Destino..."
foreach ($i in 1..20) {
    ssh @opc "ubuntu@$Destino" true
    if ($LASTEXITCODE -eq 0) { break }
    if ($i -eq 20) { Stop-Con "no hay SSH. Revisa el puerto 22, la IP y la clave (si la IP ya se uso antes: ssh-keygen -R $Destino)" }
    Start-Sleep 5
}

Write-Host '[2/4] Copiando ficheros...'
scp @opc "$Raiz\scripts\remoto.sh" "$Raiz\aws\user-data.sh" "$Raiz\aws\compose.aws.yml" "$Raiz\certs\generar_certificados" "ubuntu@${Destino}:"
if ($LASTEXITCODE -ne 0) { Stop-Con 'fallo al copiar' }

Write-Host '[3/4] Instalando y arrancando en la instancia (varios minutos)...'
ssh @opc "ubuntu@$Destino" 'sed -i ''s/\r$//'' remoto.sh && sudo bash remoto.sh'
if ($LASTEXITCODE -ne 0) { Stop-Con 'fallo en la instancia' }

Write-Host '[4/4] Descargando certificados y claves...'
$tmp = Join-Path $env:TEMP "wm-$(Get-Random)"
New-Item -ItemType Directory $tmp | Out-Null
scp @opc "ubuntu@${Destino}:certs.tgz" "$tmp\certs.tgz"
if ($LASTEXITCODE -ne 0) { Stop-Con 'fallo al descargar' }
tar -xzf "$tmp\certs.tgz" -C "$tmp"
if ($LASTEXITCODE -ne 0) { Stop-Con 'certificados dañados' }
Copy-Item "$tmp\monitor-*.p12" "$Raiz\certs\" -Force
Set-Dato 'IP' (Get-Content "$tmp\ip.txt")
Set-Dato 'API_KEY' (Get-Content "$tmp\api_key.txt")
Remove-Item -Recurse -Force $tmp
$ip = Get-Dato 'IP'
if ($ip -ne $Destino) { Write-Host "AVISO: la instancia dice que su IP publica es $ip, no $Destino" -ForegroundColor Yellow }
Write-Host ''
Write-Host "LISTO.  Front: http://${ip}:3000   Panel: http://${ip}:8080" -ForegroundColor Green
Write-Host 'IP y API_KEY guardadas en despliegue.env. Lleva la carpeta entera a los PCs del laboratorio.'

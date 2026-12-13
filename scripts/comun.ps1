# Funciones comunes de los scripts de PowerShell
$Raiz = Split-Path $PSScriptRoot
$Fichero = Join-Path $Raiz 'despliegue.env'

function Get-Dato($clave) {
    if (-not (Test-Path $Fichero)) { return '' }
    $l = Get-Content $Fichero | Where-Object { $_ -like "$clave=*" } | Select-Object -First 1
    if ($l) { return $l.Substring($clave.Length + 1).Trim() }
    return ''
}

function Set-Dato($clave, $valor) {
    if (-not (Test-Path $Fichero)) { Copy-Item (Join-Path $PSScriptRoot 'despliegue.env.ejemplo') $Fichero }
    $resto = @(Get-Content $Fichero -Encoding UTF8 | Where-Object { $_ -notlike "$clave=*" })
    [IO.File]::WriteAllLines($Fichero, [string[]]($resto + "$clave=$valor"))
}

function Stop-Con($mensaje) { Write-Host "ERROR: $mensaje" -ForegroundColor Red; exit 1 }

function Get-IP {
    $ip = Get-Dato 'IP'
    if (-not $ip) { Stop-Con 'falta la IP en despliegue.env (ejecuta antes scripts\aws.ps1 <IP>)' }
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { Stop-Con 'Docker no esta instalado' }
    cmd /c "docker info >nul 2>&1"
    if ($LASTEXITCODE -ne 0) { Stop-Con 'Docker no responde: abre Docker Desktop y espera a Engine running' }
    return $ip
}

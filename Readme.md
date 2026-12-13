# WaterManagement

Práctica de Sistemas Distribuidos (curso 2026/27, Universidad de Alicante), hecha por Alejandro Prats y Arnau Escriva.

Sistema de riego distribuido. **Release 2**: a la central, las estaciones y los operarios de la primera entrega se suman una API REST, un Front web, una oficina meteorológica, un registro de estaciones y la seguridad (TLS, cifrado AES-GCM y auditoría).

## Despliegue con scripts

Desde la raíz del proyecto, con `labsuser.pem` y `despliegue.env` (copia de `scripts/despliegue.env.ejemplo`) en ella.

| Paso | PowerShell | Ubuntu |
|---|---|---|
| AWS (instancia ya creada) | `.\scripts\aws.ps1 <IP>` | `./scripts/aws.sh <IP>` |
| Estación (PC 2) | `.\scripts\estacion.ps1 WS-01` | `./scripts/estacion.sh WS-01` |
| Operario (PC 1) | `.\scripts\operario.ps1 FO-01` | `./scripts/operario.sh FO-01` |
| Clima (PC 1) | `.\scripts\clima.ps1` | `./scripts/clima.sh` |

En PowerShell, antes: `Set-ExecutionPolicy -Scope Process Bypass`.

## Carpetas

- `WM_Central`: la central. Sockets TLS para las estaciones (5000), Kafka, SQLite y panel web (8080).
- `WM_API`: API_Central (8081). La usan el Front y WM_W.
- `WM_Front`: web de monitorización en Node.js (3000).
- `WM_Registry`: alta y baja de estaciones por API REST sobre HTTPS con certificado cliente (8443).
- `WM_WS`: estación de riego: `WM_WS_M` (monitor) y `WM_WS_E` (engine).
- `WM_FO`: operario de campo.
- `WM_W`: oficina meteorológica (OpenWeather).
- `certs/`: script que genera los certificados. Los certificados no se suben al repositorio.
- `aws/`: despliegue de la parte Cloud en una EC2.
- `compose.yml`: parte Cloud compilada desde el código, para probar en local.
- `.github/workflows/deploy.yml`: construye las ocho imágenes y las sube a Docker Hub.
- `prompts/`: prompts usados con IA.

Imágenes en Docker Hub (`alejandropraats/`): `wm-central`, `wm-api`, `wm-registry`, `wm-front`, `wm-ws-m`, `wm-ws-e`, `wm-fo` y `wm-w`.

## 1. Parte Cloud (AWS)

1. Grupo de seguridad con entrada TCP en 22, 5000, 8080, 9092, 8443, 8081 y 3000.
2. Instancia Ubuntu 22.04 con `aws/user-data.sh` pegado en los datos de usuario. Baja el compose, genera los certificados con la IP pública y arranca los contenedores. Mejor con IP elástica: los certificados llevan la IP.
3. Entrar por SSH y apuntar la clave de la API (`sudo cat /opt/wm/.env`). Copiar a los PC del laboratorio `monitor-truststore.p12` y `monitor-WS-XX.p12` de `/opt/wm/certs`.

Front: `http://<ip>:3000`. Panel de la central: `http://<ip>:8080`.

### Probar en un solo ordenador

```
docker run --rm -v ${PWD}/certs:/certs -w /certs -e HOST=host.docker.internal eclipse-temurin:17-jdk bash generar_certificados
$env:KAFKA_HOST="host.docker.internal"; $env:DOCKER_USER="alejandropraats"
docker compose -f aws/compose.aws.yml up -d
```

Si el navegador no resuelve `host.docker.internal` en el Front, usar `docker compose up -d --build` (compila desde el código).

## 2. Estaciones (PC 2)

Los certificados van en la carpeta `certs/` de la raíz del repositorio.

```
cd WM_WS
$env:CENTRAL_HOST="<ip>"; $env:BROKER_HOST="<ip>"; $env:REGISTRY_URL="https://<ip>:8443"
$env:WS_ID="WS-01"; $env:WS_UBICACION="River Park"
docker compose -p ws01 run --rm --use-aliases monitor
```

`--use-aliases` es necesario para que el engine encuentre al monitor por su nombre.

En otra terminal, con las mismas variables:

```
docker compose -p ws01 run --rm engine
```

Para otra estación se cambian `WS_ID`, `WS_UBICACION` y el nombre del proyecto (`-p ws02`). Hay certificados de `WS-01` a `WS-20`.

Menú del monitor: `1` alta en WM_Registry, `2` renovar credencial (caduca a las 24 h), `3` baja, `4` consultar, `5` ver credencial, `6` autenticarse de nuevo en la central.

Menú del engine: `r <segundos>` riego manual, `s` parar, `k` simular avería o resolverla, `e` estado, `x` alterar o restablecer la clave de cifrado, `q` salir.

## 3. Operarios y clima (PC 1)

```
docker run -it --rm -e FO_IP=<ip_del_PC> alejandropraats/wm-fo:latest <ip> 9092 FO-01
```

Dentro: `WS-01#20` pide un riego, `lista` muestra las estaciones, `salir` cierra. Operarios iniciales: `FO-01`, `FO-05`, `FO-12`.

```
cd WM_W
$env:API_URL="http://<ip>:8081"; $env:API_KEY="<clave de /opt/wm/.env>"; $env:OWM_API_KEY="<clave de OpenWeather>"
docker compose run --rm weather
```

Menú: `1` listar, `2` añadir o cambiar la ciudad de una estación, `3` eliminar, `4` cambiar la clave de OpenWeather. La clave también se puede escribir en `WM_W/data/apikey.txt`, y las ciudades en `WM_W/data/cities.txt`; los cambios se aplican sin reiniciar.

## Órdenes de la central

Desde el panel (pide la clave de la API) o por consola: `START#<ws>#<segundos>`, `BLOCK#<ws>`, `ACTIVATE#<ws>`, `REVOCAR#<ws>`, `ALTA_OPERARIO#<FO-xx>#<nombre>`, `ALTA_ESTACION#<WS-xx>#<ubicación>`. `TODAS` aplica a todas las estaciones.

## Parámetros

| Variable | Módulo | Para qué |
|---|---|---|
| `API_KEY` | central, api | clave de las operaciones que modifican |
| `KAFKA_HOST` | compose | dirección pública que anuncia Kafka |
| `TOKEN_TTL_HORAS` | central | caducidad de la credencial (24) |
| `CERT_PASSWORD` | central, registry, monitor | contraseña de los certificados |
| `FO_IP` | fo | IP del operario para la auditoría |
| `OWM_API_KEY`, `API_URL`, `API_CENTRAL_KEY` | w | OpenWeather y API_Central |

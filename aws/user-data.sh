#!/bin/bash
set -e
DOCKER_USER="alejandropraats"
REPO_RAW="https://raw.githubusercontent.com/aep49-ua/SD-p2/main"

apt-get update -y
apt-get install -y docker.io docker-compose-v2 curl
systemctl enable --now docker

TOKEN=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 300")
KAFKA_HOST=$(curl -s -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/public-ipv4)

mkdir -p /opt/wm
cd /opt/wm
# si los ficheros ya se han copiado a mano a /opt/wm, no se descargan
if [ -f compose.aws.yml ]; then cp compose.aws.yml compose.yml; else curl -fsSL "$REPO_RAW/aws/compose.aws.yml" -o compose.yml; fi

# certificados con la IP pública (el monitor comprueba que coincida); solo la primera vez, para no invalidar los ya repartidos
if [ ! -f certs/central-keystore.p12 ]; then
  mkdir -p certs
  [ -f certs/generar_certificados ] || curl -fsSL "$REPO_RAW/certs/generar_certificados" -o certs/generar_certificados
  docker run --rm -v /opt/wm/certs:/certs -w /certs -e HOST="$KAFKA_HOST" eclipse-temurin:17-jdk bash generar_certificados
fi

# clave de API: se conserva si ya había; WM_W y el panel la necesitan (está en /opt/wm/.env)
API_KEY=$(grep -s '^API_KEY=' .env | cut -d= -f2)
API_KEY=${API_KEY:-$(openssl rand -hex 16)}
printf "KAFKA_HOST=%s\nDOCKER_USER=%s\nAPI_KEY=%s\n" "$KAFKA_HOST" "$DOCKER_USER" "$API_KEY" > .env
docker compose up -d

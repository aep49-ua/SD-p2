#!/bin/bash
# Se ejecuta en la instancia (lo llama aws.sh / aws.ps1): sudo bash remoto.sh
set -e
DIR=$(cd "$(dirname "$0")" && pwd)
cd "$DIR"
sed -i 's/\r$//' user-data.sh compose.aws.yml generar_certificados
# en una instancia recién creada apt está ocupado hasta que termina cloud-init
if command -v cloud-init >/dev/null; then cloud-init status --wait >/dev/null 2>&1 || true; fi

mkdir -p /opt/wm/certs
cp compose.aws.yml /opt/wm/
cp generar_certificados /opt/wm/certs/
ANTES=$(grep -s '^KAFKA_HOST=' /opt/wm/.env | cut -d= -f2 || true)
bash user-data.sh
cd /opt/wm
AHORA=$(grep '^KAFKA_HOST=' .env | cut -d= -f2)
# si la IP ha cambiado, los certificados antiguos ya no valen
if [ -n "$ANTES" ] && [ "$ANTES" != "$AHORA" ]; then
  echo "La IP ha cambiado ($ANTES -> $AHORA): se regeneran los certificados"
  rm certs/central-keystore.p12
  bash "$DIR/user-data.sh"
  docker compose restart central registry
fi
docker compose pull -q
docker compose up -d

echo "Esperando a que arranque todo..."
for i in $(seq 1 90); do
  if curl -s http://localhost:8081/salud | grep -q '"central" *: *"OK"'; then LISTO=1; break; fi
  sleep 2
done
[ -n "$LISTO" ] || { docker compose ps; echo "ERROR: la Central no responde; mira 'sudo docker logs wm-central-1'"; exit 1; }

TMP=$(mktemp -d)
cp certs/monitor-*.p12 "$TMP/"
grep '^API_KEY=' .env | cut -d= -f2 > "$TMP/api_key.txt"
echo "$AHORA" > "$TMP/ip.txt"
tar czf "$DIR/certs.tgz" -C "$TMP" .
rm -rf "$TMP"
chown "${SUDO_USER:-root}" "$DIR/certs.tgz"
chmod 600 "$DIR/certs.tgz"
docker compose ps --format '{{.Name}}  {{.Status}}'

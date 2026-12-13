#!/bin/bash
# Despliega la parte Cloud en una instancia ya creada: ./scripts/aws.sh <IP> [labsuser.pem]
source "$(dirname "$0")/comun.sh"
[ -n "$1" ] || error "uso: $0 <IP_de_la_instancia> [fichero.pem]"
DESTINO=$1
CLAVE=${2:-$RAIZ/labsuser.pem}
[ -f "$CLAVE" ] || error "no encuentro la clave SSH $CLAVE (AWS Academy -> Download PEM)"
chmod 400 "$CLAVE" 2>/dev/null || true
OPC=(-i "$CLAVE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

echo "[1/4] Conectando con $DESTINO..."
for i in $(seq 1 20); do ssh "${OPC[@]}" ubuntu@$DESTINO true && break; [ $i = 20 ] && error "no hay SSH. Revisa el puerto 22, la IP y la clave (si la IP ya se usó antes: ssh-keygen -R $DESTINO)"; sleep 5; done

echo "[2/4] Copiando ficheros..."
scp "${OPC[@]}" "$RAIZ/scripts/remoto.sh" "$RAIZ/aws/user-data.sh" "$RAIZ/aws/compose.aws.yml" "$RAIZ/certs/generar_certificados" ubuntu@$DESTINO: || error "fallo al copiar"

echo "[3/4] Instalando y arrancando en la instancia (varios minutos)..."
ssh "${OPC[@]}" ubuntu@$DESTINO "sed -i 's/\r$//' remoto.sh && sudo bash remoto.sh" || error "fallo en la instancia"

echo "[4/4] Descargando certificados y claves..."
TMP=$(mktemp -d)
scp "${OPC[@]}" ubuntu@$DESTINO:certs.tgz "$TMP/" || error "fallo al descargar"
tar xzf "$TMP/certs.tgz" -C "$TMP" || error "certificados dañados"
cp "$TMP"/monitor-*.p12 "$RAIZ/certs/" || error "no se han podido copiar los certificados"
guardar IP "$(cat "$TMP/ip.txt")"
guardar API_KEY "$(cat "$TMP/api_key.txt")"
IP=$(leer IP)
[ "$IP" = "$DESTINO" ] || echo "AVISO: la instancia dice que su IP pública es $IP, no $DESTINO"
rm -rf "$TMP"
echo
echo "LISTO.  Front: http://$IP:3000   Panel: http://$IP:8080"
echo "IP y API_KEY guardadas en despliegue.env. Lleva la carpeta entera a los PCs del laboratorio."

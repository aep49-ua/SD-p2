#!/bin/bash
# PC 1: ./scripts/operario.sh [FO-01]
source "$(dirname "$0")/comun.sh"
ID=${1:-FO-01}; ID=${ID^^}
cargar
KAFKA=$(leer BROKER_PORT)
MIIP=$(ip route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p')
docker pull -q alejandropraats/wm-fo:latest >/dev/null || echo "AVISO: no se ha podido actualizar la imagen"
exec docker run -it --rm -e FO_IP="${MIIP:-desconocida}" alejandropraats/wm-fo:latest $IP ${KAFKA:-9092} $ID

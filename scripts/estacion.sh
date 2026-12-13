#!/bin/bash
# PC 2: ./scripts/estacion.sh WS-01 ["Ubicación"]        abre monitor y engine
#       ./scripts/estacion.sh WS-01 "" monitor|engine    arranca solo uno en esta terminal
source "$(dirname "$0")/comun.sh"
ID=${1^^}
[[ $ID =~ ^WS-[0-9]{2}$ ]] || error "uso: $0 WS-01 [\"Ubicación\"] [monitor|engine]"
cargar
case $ID in
  WS-01) DEF="River Park" ;; WS-02) DEF="Riverside Gardens" ;; WS-03) DEF="Central Park" ;; WS-04) DEF="North Roundabout" ;; *) DEF="Zona $ID" ;;
esac
export CENTRAL_HOST=$IP BROKER_HOST=$IP REGISTRY_URL=https://$IP:8443 WS_ID=$ID WS_UBICACION="${2:-$DEF}"
PUERTO=$(leer CENTRAL_PORT); [ -n "$PUERTO" ] && export CENTRAL_PORT=$PUERTO
PUERTO=$(leer BROKER_PORT); [ -n "$PUERTO" ] && export BROKER_PORT=$PUERTO
P=${ID,,}; P=${P/-/}
[ -f "$RAIZ/certs/monitor-$ID.p12" ] || error "no está certs/monitor-$ID.p12 (copia la carpeta después de ejecutar aws; solo hay WS-01 a WS-20)"
cd "$RAIZ/WM_WS"
case $3 in
  monitor) exec docker compose -p $P run --rm --use-aliases monitor ;;
  engine)  exec docker compose -p $P run --rm engine ;;
esac

# quita restos de un arranque anterior de esta estación y baja las imágenes nuevas
VIEJOS=$(docker ps -aq --filter label=com.docker.compose.project=$P); [ -n "$VIEJOS" ] && docker rm -f $VIEJOS >/dev/null
docker compose pull -q || echo "AVISO: no se han podido actualizar las imágenes"
if [ -n "$DISPLAY$WAYLAND_DISPLAY" ] && command -v gnome-terminal >/dev/null; then
  gnome-terminal --title="MONITOR $ID" -- bash -c "docker compose -p $P run --rm --use-aliases monitor; exec bash"
  sleep 5
  gnome-terminal --title="ENGINE $ID" -- bash -c "docker compose -p $P run --rm engine; exec bash"
  echo "En la ventana MONITOR pulsa 1 para registrar la estación."
else
  echo "Sin escritorio para abrir ventanas. Usa dos terminales:"
  echo "  ./scripts/estacion.sh $ID \"$WS_UBICACION\" monitor"
  echo "  ./scripts/estacion.sh $ID \"$WS_UBICACION\" engine"
fi

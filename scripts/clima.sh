#!/bin/bash
# PC 1: ./scripts/clima.sh
source "$(dirname "$0")/comun.sh"
cargar
export API_URL=http://$IP:8081 API_KEY=$(leer API_KEY) OWM_API_KEY=$(leer OWM_API_KEY)
[ -n "$API_KEY" ] || error "falta API_KEY en despliegue.env"
[ -n "$OWM_API_KEY" ] || echo "AVISO: falta OWM_API_KEY en despliegue.env; ponla con la opción 4 del menú"
cd "$RAIZ/WM_W"
mkdir -p data
[ -f data/cities.txt ] || printf 'WS-01=Alicante,ES\nWS-02=Elche,ES\n' > data/cities.txt
docker compose pull -q || echo "AVISO: no se ha podido actualizar la imagen"
exec docker compose run --rm weather

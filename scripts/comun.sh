# Funciones comunes de los scripts de Ubuntu (se carga con "source")
RAIZ=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
FICHERO="$RAIZ/despliegue.env"

leer() { [ -f "$FICHERO" ] && sed -n "s/^$1=//p" "$FICHERO" | tr -d '\r' | head -1; }

guardar() {
  [ -f "$FICHERO" ] || cp "$RAIZ/scripts/despliegue.env.ejemplo" "$FICHERO"
  grep -v "^$1=" "$FICHERO" > "$FICHERO.tmp" || true
  echo "$1=$2" >> "$FICHERO.tmp"
  mv "$FICHERO.tmp" "$FICHERO"
}

error() { echo "ERROR: $*" >&2; exit 1; }

cargar() {
  IP=$(leer IP)
  [ -n "$IP" ] || error "falta la IP en despliegue.env (ejecuta antes scripts/aws.sh <IP>)"
  command -v docker >/dev/null || error "Docker no está instalado"
  docker info >/dev/null 2>&1 || error "Docker no responde (¿está arrancado? ¿estás en el grupo docker?)"
}

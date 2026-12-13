// API_Central de mentira, solo para ver el Front sin Kafka ni SQLite. NO es parte del sistema.
// Uso: node pruebas/mock-api.js [puerto]   (por defecto 8081, el mismo que WM_API)

const http = require('http');

const PUERTO = parseInt(process.argv[2] || '8081', 10);
const ahora = () => new Date().toISOString().replace('T', ' ').substring(0, 19);
const hace = (s) => new Date(Date.now() - s * 1000).toISOString().replace('T', ' ').substring(0, 19);
const inicio = Date.now();

function datos(ruta) {
    // el riego de WS-01 va subiendo como uno de verdad
    const seg = (Date.now() - inicio) / 1000;
    const caudal = 11.5 + Math.sin(seg) * 0.4;
    const volumen = 4.2 + seg * (caudal / 60);

    if (ruta === '/salud') return { api: 'OK', bd: 'OK' };
    if (ruta === '/ws') return [
        { id: 'WS-01', ubicacion: 'Alicante', estado: 'REGANDO', caudal, volumen, operario: 'FO-01', fuera_servicio: 0, ultima_conexion: ahora(), registrada: true, tiene_token: true, tiene_clave: true, alerta_clima: null },
        { id: 'WS-02', ubicacion: 'Elche', estado: 'DISPONIBLE', caudal: 0, volumen: 0, operario: null, fuera_servicio: 0, ultima_conexion: ahora(), registrada: true, tiene_token: true, tiene_clave: true, alerta_clima: null },
        { id: 'WS-03', ubicacion: 'Madrid', estado: 'FUERA_DE_SERVICIO', caudal: 0, volumen: 0, operario: null, fuera_servicio: 1, ultima_conexion: hace(40), registrada: true, tiene_token: true, tiene_clave: true, alerta_clima: 'HELADA' },
        { id: 'WS-04', ubicacion: 'Valencia', estado: 'LEAK', caudal: 0, volumen: 0, operario: null, fuera_servicio: 0, ultima_conexion: hace(12), registrada: true, tiene_token: true, tiene_clave: true, alerta_clima: null },
        { id: 'WS-05', ubicacion: 'Murcia', estado: 'DESCONECTADA', caudal: 0, volumen: 0, operario: null, fuera_servicio: 0, ultima_conexion: hace(900), registrada: false, tiene_token: false, tiene_clave: false, alerta_clima: null }
    ];
    if (ruta === '/operarios') return [
        { id: 'FO-01', nombre: 'Marta', activo: 1, estacion_actual: 'WS-01' },
        { id: 'FO-02', nombre: 'Luis', activo: 1, estacion_actual: null }
    ];
    if (ruta === '/riegos') return [
        { id: 7, estacion: 'WS-01', operario: 'FO-01', fecha_inicio: hace(20), caudal, volumen }
    ];
    if (ruta === '/alertas') return [
        { id: 3, estacion: 'WS-03', motivo: 'HELADA', temperatura: -1.5, fecha_inicio: hace(60) }
    ];
    if (ruta === '/clima') return [
        { estacion: 'WS-01', ciudad: 'Alicante', temperatura: 17.4, descripcion: 'cielo claro', lluvia: false, ultima_actualizacion: ahora() },
        { estacion: 'WS-02', ciudad: 'Elche', temperatura: 16.9, descripcion: 'algo de nubes', lluvia: false, ultima_actualizacion: ahora() },
        { estacion: 'WS-03', ciudad: 'Madrid', temperatura: -1.5, descripcion: 'cielo claro', lluvia: false, ultima_actualizacion: ahora() },
        { estacion: 'WS-04', ciudad: 'Valencia', temperatura: 11.2, descripcion: 'lluvia ligera', lluvia: true, ultima_actualizacion: ahora() }
    ];
    if (ruta === '/eventos') return [
        { id: 5, fecha: hace(8), ip_origen: '10.0.0.5', actor: 'WM_W', accion: 'ERROR', descripcion: 'Imposible conectar con Kafka. Alerta LLUVIA de WS-04 sin notificar a Central' },
        { id: 4, fecha: hace(60), ip_origen: '10.0.0.5', actor: 'WM_W', accion: 'ALERTA_CLIMA_ON', descripcion: 'WS-03 -> HELADA (-1.5 ºC)' },
        { id: 3, fecha: hace(300), ip_origen: '10.0.0.5', actor: 'WM_W', accion: 'ALERTA_CLIMA_OFF', descripcion: 'WS-02 -> alerta cancelada' },
        { id: 2, fecha: hace(420), ip_origen: '10.0.0.9', actor: 'DESCONOCIDO', accion: 'API_AUTH_FALLIDA', descripcion: 'PUT /alertas/WS-01 sin clave válida' },
        { id: 1, fecha: hace(900), ip_origen: '10.0.0.5', actor: 'WM_W', accion: 'ALERTA_CLIMA_ON', descripcion: 'WS-02 -> LLUVIA (0.0 ºC)' }
    ];
    return null;
}

http.createServer((req, res) => {
    const ruta = req.url.split('?')[0];
    const cuerpo = datos(ruta);
    res.writeHead(cuerpo ? 200 : 404, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
    res.end(JSON.stringify(cuerpo || { error: 'Recurso no encontrado' }));
}).listen(PUERTO, () => console.log('API de mentira en http://localhost:' + PUERTO));

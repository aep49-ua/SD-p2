// Front de WaterManagement: sirve la página de monitorización. No tiene lógica propia,
// la página pide todos los datos a API_Central desde el navegador.
// Uso: node server.js [puerto_front] [url_api]    (por defecto 3000 y http://localhost:8081)

const http = require('http');
const fs = require('fs');
const path = require('path');

const PUERTO = parseInt(process.argv[2] || process.env.PORT || '3000', 10);
const API_URL = process.argv[3] || process.env.API_URL || 'http://localhost:8081';

const servidor = http.createServer((req, res) => {
    const ruta = req.url.split('?')[0];

    // la página lee de aquí la dirección de la API, así se cambia sin tocar el HTML
    if (ruta === '/config.js') {
        res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'no-store' });
        res.end('var API_URL = ' + JSON.stringify(API_URL) + ';');
        return;
    }

    // solo hay una página
    if (ruta === '/' || ruta === '/index.html') {
        fs.readFile(path.join(__dirname, 'public', 'index.html'), (err, datos) => {
            if (err) {
                res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
                res.end('No se pudo leer index.html');
                return;
            }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
            res.end(datos);
        });
        return;
    }

    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('No encontrado');
});

servidor.listen(PUERTO, () => {
    console.log('Front en http://localhost:' + PUERTO);
    console.log('Consultando la API en ' + API_URL);
});

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;

public class ApiRest {

    // serializeNulls para que campos como alerta_clima salgan como null y no desaparezcan del JSON
    private static final Gson GSON = new GsonBuilder().serializeNulls().create();

    // clave que tienen que mandar los PUT y DELETE en la cabecera X-API-Key; si no se define, no se pide
    private static final String API_KEY = System.getenv("API_KEY");

    // origen que puede llamar desde un navegador (el Front); por defecto cualquiera
    private static final String CORS_ORIGIN = System.getenv("CORS_ORIGIN") != null ? System.getenv("CORS_ORIGIN") : "*";

    // motivos de alerta que manda WM_W
    private static final Set<String> MOTIVOS = Set.of("HELADA", "LLUVIA");

    // cada recurso (ws, alertas, ...) tiene su manejador; ruta = ["", recurso, id]
    private interface Manejador {
        void atender(HttpExchange ex, String[] ruta) throws Exception;
    }

    // servidor HTTP de la API; usa el HttpServer que ya trae Java, igual que el panel de Central
    public static void iniciar(int puerto) throws IOException {
        HttpServer servidor = HttpServer.create(new InetSocketAddress(puerto), 0);
        // 8 hilos: el Front se puede abrir desde varios navegadores a la vez
        servidor.setExecutor(Executors.newFixedThreadPool(8));

        registrar(servidor, "ws", ApiRest::atenderEstaciones);
        registrar(servidor, "operarios", ApiRest::atenderOperarios);
        registrar(servidor, "riegos", ApiRest::atenderRiegos);
        registrar(servidor, "alertas", ApiRest::atenderAlertas);
        registrar(servidor, "clima", ApiRest::atenderClima);
        registrar(servidor, "eventos", ApiRest::atenderEventos);
        registrar(servidor, "salud", ApiRest::atenderSalud);

        // la raíz solo dice qué recursos hay; cualquier otra ruta es un 404
        servidor.createContext("/", ex -> {
            try {
                if (ex.getRequestMethod().equals("OPTIONS")) {
                    responderVacio(ex, 204);
                } else if (ex.getRequestURI().getPath().equals("/")) {
                    Map<String, Object> info = new LinkedHashMap<>();
                    info.put("api", "API_Central");
                    info.put("recursos", new String[] {"/ws", "/operarios", "/riegos", "/alertas", "/clima", "/eventos", "/salud"});
                    responder(ex, 200, info);
                } else {
                    error(ex, 404, "Recurso no encontrado");
                }
            } catch (IOException e) {
                System.err.println("[API] Error al responder: " + e.getMessage());
            }
        });

        servidor.start();
    }

    // engancha un recurso al servidor; aquí se controla CORS, la ruta y los errores para todos igual
    private static void registrar(HttpServer servidor, String recurso, Manejador manejador) {
        servidor.createContext("/" + recurso, ex -> {
            try {
                // antes de llamar desde otro origen el navegador pregunta con OPTIONS si puede (CORS)
                if (ex.getRequestMethod().equals("OPTIONS")) {
                    responderVacio(ex, 204);
                    return;
                }
                // el contexto también casa con /wsXX, así que se comprueba el recurso entero
                String[] ruta = ex.getRequestURI().getPath().split("/");
                if (ruta.length < 2 || !ruta[1].equals(recurso) || ruta.length > 3) {
                    error(ex, 404, "Recurso no encontrado");
                    return;
                }
                manejador.atender(ex, ruta);
            } catch (Exception e) {
                System.err.println("[API] " + ex.getRequestMethod() + " " + ex.getRequestURI().getPath() + " -> " + e.getMessage());
                try {
                    // un fallo de BD no es un fallo de la API: se avisa de que el servicio no está disponible
                    if (e.getMessage() != null && e.getMessage().startsWith("Error BD")) {
                        error(ex, 503, "Base de datos no disponible");
                    } else {
                        error(ex, 500, "Error interno de la API");
                    }
                } catch (IOException ioe) {
                    System.err.println("[API] Error al responder: " + ioe.getMessage());
                }
            }
        });
    }

    // GET /ws y GET /ws/{id}
    private static void atenderEstaciones(HttpExchange ex, String[] ruta) throws Exception {
        if (!soloMetodo(ex, "GET")) return;
        if (ruta.length == 2) {
            responder(ex, 200, ApiDAO.listarEstaciones());
            return;
        }
        Map<String, Object> estacion = ApiDAO.obtenerEstacion(ruta[2]);
        if (estacion == null) {
            error(ex, 404, "La estación " + ruta[2] + " no existe");
        } else {
            responder(ex, 200, estacion);
        }
    }

    // GET /operarios
    private static void atenderOperarios(HttpExchange ex, String[] ruta) throws Exception {
        if (!soloMetodo(ex, "GET")) return;
        if (ruta.length != 2) {
            error(ex, 404, "Recurso no encontrado");
            return;
        }
        responder(ex, 200, ApiDAO.listarOperarios());
    }

    // GET /riegos: solo los que están en curso
    private static void atenderRiegos(HttpExchange ex, String[] ruta) throws Exception {
        if (!soloMetodo(ex, "GET")) return;
        if (ruta.length != 2) {
            error(ex, 404, "Recurso no encontrado");
            return;
        }
        responder(ex, 200, ApiDAO.listarRiegosEnCurso());
    }

    // GET /eventos?limite=N: auditoría, del más reciente al más antiguo
    private static void atenderEventos(HttpExchange ex, String[] ruta) throws Exception {
        if (!soloMetodo(ex, "GET")) return;
        if (ruta.length != 2) {
            error(ex, 404, "Recurso no encontrado");
            return;
        }
        int limite = 100;
        String query = ex.getRequestURI().getRawQuery();
        if (query != null && query.startsWith("limite=")) {
            try {
                limite = Math.min(Math.max(Integer.parseInt(query.substring(7)), 1), 500);
            } catch (NumberFormatException e) {
                error(ex, 400, "El límite debe ser un número entero");
                return;
            }
        }
        responder(ex, 200, ApiDAO.listarEventos(limite));
    }

    // GET /salud: la API responde aunque la BD o Kafka no estén, y dice cómo está la BD
    private static void atenderSalud(HttpExchange ex, String[] ruta) throws Exception {
        if (!soloMetodo(ex, "GET")) return;
        Map<String, Object> estado = new LinkedHashMap<>();
        estado.put("api", "OK");
        estado.put("bd", ApiDAO.comprobarBD() ? "OK" : "NO_DISPONIBLE");
        responder(ex, 200, estado);
    }

    // GET /alertas, GET /alertas/{ws}, PUT /alertas/{ws} (activar) y DELETE /alertas/{ws} (cancelar)
    private static void atenderAlertas(HttpExchange ex, String[] ruta) throws Exception {
        String metodo = ex.getRequestMethod();
        if (metodo.equals("GET")) {
            if (ruta.length == 2) {
                responder(ex, 200, ApiDAO.listarAlertasActivas());
                return;
            }
            Map<String, Object> alerta = ApiDAO.obtenerAlertaActiva(ruta[2]);
            if (alerta == null) {
                error(ex, 404, "La estación " + ruta[2] + " no tiene alerta activa");
            } else {
                responder(ex, 200, alerta);
            }
        } else if (metodo.equals("PUT") || metodo.equals("DELETE")) {
            if (ruta.length != 3) {
                error(ex, 400, "Falta el id de la estación: /alertas/{ws}");
                return;
            }
            if (!autenticado(ex)) return;
            if (metodo.equals("PUT")) {
                activarAlerta(ex, ruta[2]);
            } else {
                cancelarAlerta(ex, ruta[2]);
            }
        } else {
            metodoNoPermitido(ex, "GET, PUT, DELETE");
        }
    }

    // WM_W avisa de helada o lluvia: se avisa a Central por Kafka y se guarda la alerta
    private static void activarAlerta(HttpExchange ex, String idWS) throws Exception {
        JsonObject cuerpo = leerJson(ex);
        if (cuerpo == null) return;

        String motivo = texto(cuerpo, "motivo");
        motivo = motivo == null ? "" : motivo.toUpperCase();
        if (!MOTIVOS.contains(motivo)) {
            error(ex, 400, "El motivo debe ser HELADA o LLUVIA");
            return;
        }
        Double temperatura = numero(cuerpo, "temperatura");

        if (!ApiDAO.estacionExiste(idWS)) {
            error(ex, 404, "La estación " + idWS + " no existe");
            return;
        }
        // WM_W repite el aviso mientras dure el mal tiempo; si ya está activa no se vuelve a avisar a Central
        if (ApiDAO.obtenerAlertaActiva(idWS) != null) {
            responder(ex, 200, mensaje("La alerta de " + idWS + " ya estaba activa"));
            return;
        }

        // primero Kafka y luego la BD: si Kafka falla no queda guardada una alerta que Central no conoce, y WM_W reintenta
        String trama = "ALERTA_CLIMA#" + idWS + "#" + motivo + "#" + (temperatura == null ? "" : String.format(Locale.US, "%.1f", temperatura));
        if (!WM_API.notificarCentral(trama)) {
            ApiDAO.registrarEvento(ipOrigen(ex), "WM_W", "ERROR", "Imposible conectar con Kafka. Alerta " + motivo + " de " + idWS + " sin notificar a Central");
            error(ex, 503, "Imposible conectar con Kafka. La alerta de " + idWS + " no se ha notificado a Central");
            return;
        }
        ApiDAO.abrirAlerta(idWS, motivo, temperatura);
        ApiDAO.registrarEvento(ipOrigen(ex), "WM_W", "ALERTA_CLIMA_ON",
                idWS + " -> " + motivo + (temperatura == null ? "" : " (" + String.format(Locale.US, "%.1f", temperatura) + " ºC)"));
        System.out.println("[API] Alerta " + motivo + " activada en " + idWS);
        responder(ex, 200, mensaje("Alerta de " + idWS + " activada (" + motivo + ")"));
    }

    // WM_W avisa de que ha vuelto el buen tiempo: se avisa a Central y se cierra la alerta
    private static void cancelarAlerta(HttpExchange ex, String idWS) throws Exception {
        if (!ApiDAO.estacionExiste(idWS)) {
            error(ex, 404, "La estación " + idWS + " no existe");
            return;
        }
        if (ApiDAO.obtenerAlertaActiva(idWS) == null) {
            error(ex, 404, "La estación " + idWS + " no tiene alerta activa");
            return;
        }
        // si Kafka falla la alerta se queda abierta y WM_W vuelve a intentar la cancelación
        if (!WM_API.notificarCentral("ALERTA_CLIMA_FIN#" + idWS)) {
            ApiDAO.registrarEvento(ipOrigen(ex), "WM_W", "ERROR", "Imposible conectar con Kafka. Cancelación de la alerta de " + idWS + " sin notificar a Central");
            error(ex, 503, "Imposible conectar con Kafka. La cancelación de " + idWS + " no se ha notificado a Central");
            return;
        }
        ApiDAO.cerrarAlerta(idWS);
        ApiDAO.registrarEvento(ipOrigen(ex), "WM_W", "ALERTA_CLIMA_OFF", idWS + " -> alerta cancelada");
        System.out.println("[API] Alerta cancelada en " + idWS);
        responder(ex, 200, mensaje("Alerta de " + idWS + " cancelada"));
    }

    // GET /clima, GET /clima/{ws} y PUT /clima/{ws} (WM_W manda lo que mide cada 4 s)
    private static void atenderClima(HttpExchange ex, String[] ruta) throws Exception {
        String metodo = ex.getRequestMethod();
        if (metodo.equals("GET")) {
            if (ruta.length == 2) {
                responder(ex, 200, ApiDAO.listarClima());
                return;
            }
            Map<String, Object> clima = ApiDAO.obtenerClima(ruta[2]);
            if (clima == null) {
                error(ex, 404, "No hay clima para " + ruta[2]);
            } else {
                responder(ex, 200, clima);
            }
        } else if (metodo.equals("PUT")) {
            if (ruta.length != 3) {
                error(ex, 400, "Falta el id de la estación: /clima/{ws}");
                return;
            }
            if (!autenticado(ex)) return;
            JsonObject cuerpo = leerJson(ex);
            if (cuerpo == null) return;

            Double temperatura = numero(cuerpo, "temperatura");
            if (temperatura == null) {
                error(ex, 400, "Falta la temperatura (número)");
                return;
            }
            if (!ApiDAO.estacionExiste(ruta[2])) {
                error(ex, 404, "La estación " + ruta[2] + " no existe");
                return;
            }
            // no se anota en la auditoría: llega cada 4 s por estación y la llenaría de ruido
            ApiDAO.guardarClima(ruta[2], texto(cuerpo, "ciudad"), temperatura, texto(cuerpo, "descripcion"), booleano(cuerpo, "lluvia"));
            responder(ex, 200, mensaje("Clima de " + ruta[2] + " guardado"));
        } else {
            metodoNoPermitido(ex, "GET, PUT");
        }
    }

    // comprueba la clave de los PUT y DELETE; si es incorrecta responde 401 y lo anota en la auditoría
    private static boolean autenticado(HttpExchange ex) throws IOException {
        if (API_KEY == null || API_KEY.isEmpty()) {
            return true;
        }
        String recibida = ex.getRequestHeaders().getFirst("X-API-Key");
        if (recibida != null && MessageDigest.isEqual(recibida.getBytes(StandardCharsets.UTF_8), API_KEY.getBytes(StandardCharsets.UTF_8))) {
            return true;
        }
        ApiDAO.registrarEvento(ipOrigen(ex), "EXTERNO", "API_AUTH_FALLIDA", ex.getRequestMethod() + " " + ex.getRequestURI().getPath());
        error(ex, 401, "Clave de API incorrecta o ausente");
        return false;
    }

    // la ip desde la que llega la petición, para la auditoría
    private static String ipOrigen(HttpExchange ex) {
        return ex.getRemoteAddress().getAddress().getHostAddress();
    }

    // lee el cuerpo como JSON; si no lo es responde 400 y devuelve null
    private static JsonObject leerJson(HttpExchange ex) throws IOException {
        try {
            String contenido = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            return JsonParser.parseString(contenido).getAsJsonObject();
        } catch (Exception e) {
            error(ex, 400, "El cuerpo debe ser un JSON válido");
            return null;
        }
    }

    // saca un texto del JSON; null si no está
    private static String texto(JsonObject json, String clave) {
        JsonElement e = json.get(clave);
        return e != null && e.isJsonPrimitive() ? e.getAsString() : null;
    }

    // saca un número del JSON; null si no está o no es un número
    private static Double numero(JsonObject json, String clave) {
        JsonElement e = json.get(clave);
        return e != null && e.isJsonPrimitive() && e.getAsJsonPrimitive().isNumber() ? e.getAsDouble() : null;
    }

    // saca un booleano del JSON; false si no está
    private static boolean booleano(JsonObject json, String clave) {
        JsonElement e = json.get(clave);
        return e != null && e.isJsonPrimitive() && e.getAsJsonPrimitive().isBoolean() && e.getAsBoolean();
    }

    private static Map<String, Object> mensaje(String texto) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("mensaje", texto);
        return m;
    }

    // si el método no es el permitido responde 405 y devuelve false
    private static boolean soloMetodo(HttpExchange ex, String permitido) throws IOException {
        if (ex.getRequestMethod().equals(permitido)) {
            return true;
        }
        metodoNoPermitido(ex, permitido);
        return false;
    }

    private static void metodoNoPermitido(HttpExchange ex, String permitidos) throws IOException {
        ex.getResponseHeaders().set("Allow", permitidos);
        error(ex, 405, "Método no permitido. Usa: " + permitidos);
    }

    private static void error(HttpExchange ex, int codigo, String texto) throws IOException {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", texto);
        responder(ex, codigo, m);
    }

    // cabeceras comunes: CORS para que el Front pueda llamar desde el navegador y no-store para que no se quede con un estado antiguo
    private static void cabeceras(HttpExchange ex) {
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", CORS_ORIGIN);
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, X-API-Key");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
    }

    // manda la respuesta en JSON
    private static void responder(HttpExchange ex, int codigo, Object cuerpo) throws IOException {
        byte[] datos = GSON.toJson(cuerpo).getBytes(StandardCharsets.UTF_8);
        cabeceras(ex);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(codigo, datos.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(datos);
        }
    }

    // respuesta sin cuerpo (la de OPTIONS)
    private static void responderVacio(HttpExchange ex, int codigo) throws IOException {
        cabeceras(ex);
        ex.sendResponseHeaders(codigo, -1);
        ex.close();
    }
}

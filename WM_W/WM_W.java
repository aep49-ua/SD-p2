import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;


 
public class WM_W {

    // ---------- Punto de enganche con API_Central ----------
    /** Cada método devuelve true si la Central aceptó la notificación (si no, se reintenta en el siguiente ciclo). */
    public interface CentralNotifier {
        /** Clima actual de una WS (informativo, para el Dashboard). */
        void weather(String wsId, String city, double tempC, String condition, boolean adverse);
        /** Alerta climática: la Central debe parar la WS. reason = HELADA | LLUVIA | HELADA+LLUVIA */
        boolean alert(String wsId, String city, double tempC, String condition, String reason);
        /** Fin de la alerta: la Central debe restaurar la WS. */
        boolean cancel(String wsId, String city, double tempC, String condition);
        /** Un error de WM_W que debe verse también en el Front. */
        void error(String descripcion);
        /** Aviso de que ese error ya se ha resuelto. */
        void recuperado(String descripcion);
    }

    /** Cliente REST de API_Central: WM_W nunca habla directamente con WM_Central. */
    static class ApiNotifier implements CentralNotifier {
        private final String base;
        private final String apiKey;
        private volatile long ultimoAviso = 0;

        ApiNotifier(String base, String apiKey) {
            this.base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
            this.apiKey = apiKey;
        }

        /** PUT /clima/{ws}: lo que mide WM_W cada 4 s, para el Dashboard. */
        public void weather(String wsId, String city, double tempC, String condition, boolean adverse) {
            String json = String.format(Locale.US, "{\"ciudad\":\"%s\",\"temperatura\":%.1f,\"descripcion\":\"%s\",\"lluvia\":%b}",
                    esc(city), tempC, esc(condition),
                    condition.equals("Rain") || condition.equals("Drizzle") || condition.equals("Thunderstorm"));
            llamar("PUT", "/clima/" + enc(wsId), json);
        }

        /** PUT /alertas/{ws}: API_Central avisa a Kafka y la Central para la WS. La API solo admite HELADA o LLUVIA. */
        public boolean alert(String wsId, String city, double tempC, String condition, String reason) {
            String motivo = reason.contains("HELADA") ? "HELADA" : "LLUVIA";
            String json = String.format(Locale.US, "{\"motivo\":\"%s\",\"temperatura\":%.1f}", motivo, tempC);
            int codigo = llamar("PUT", "/alertas/" + enc(wsId), json);
            return codigo == 200;
        }

        /** DELETE /alertas/{ws}: fin de la alerta. Un 404 quiere decir que la API ya no tiene alerta abierta, y vale igual. */
        public boolean cancel(String wsId, String city, double tempC, String condition) {
            int codigo = llamar("DELETE", "/alertas/" + enc(wsId), null);
            return codigo == 200 || codigo == 404;
        }

        /** POST /eventos: un error de WM_W (por ejemplo OpenWeather caído) para que salga en el Front. */
        public void error(String descripcion) {
            evento("ERROR_CLIMA", descripcion);
        }

        public void recuperado(String descripcion) {
            evento("CLIMA_RECUPERADO", descripcion);
        }

        private void evento(String accion, String descripcion) {
            llamar("POST", "/eventos", String.format("{\"actor\":\"WM_W\",\"accion\":\"%s\",\"descripcion\":\"%s\"}", accion, esc(descripcion)));
        }

        /** Devuelve el código HTTP, o -1 si API_Central no responde (se avisa por consola como mucho cada 10 s). */
        private int llamar(String metodo, String ruta, String json) {
            try {
                HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(base + ruta)).timeout(Duration.ofSeconds(5));
                if (!apiKey.isEmpty()) b.header("X-API-Key", apiKey);
                if (json != null) b.header("Content-Type", "application/json");
                switch (metodo) {
                    case "PUT": b.PUT(HttpRequest.BodyPublishers.ofString(json)); break;
                    case "POST": b.POST(HttpRequest.BodyPublishers.ofString(json)); break;
                    default: b.DELETE();
                }
                HttpResponse<String> resp = http.send(b.build(), BodyHandlers.ofString());
                if (resp.statusCode() >= 400 && resp.statusCode() != 404) {
                    log("API_Central rechazó " + metodo + " " + ruta + " (" + resp.statusCode() + "): " + resp.body());
                }
                return resp.statusCode();
            } catch (Exception e) {
                if (System.currentTimeMillis() - ultimoAviso > 10000) {
                    ultimoAviso = System.currentTimeMillis();
                    log("Imposible conectar con API_Central (" + base + "): " + e.getMessage());
                }
                return -1;
            }
        }
    }

    // ---------- Configuración ----------
    private static final Path CITIES_FILE = Paths.get(env("CITIES_FILE", "cities.txt"));
    // la clave de OpenWeather puede estar en este fichero (lo escribe la opción 4 del menú) o en OWM_API_KEY
    private static final Path KEY_FILE = Paths.get(env("OWM_KEY_FILE", CITIES_FILE.resolveSibling("apikey.txt").toString()));
    private static final long PERIOD_SECONDS = 4;
    private static final double FREEZE_THRESHOLD_C = 0.0;
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // ---------- Estado ----------
    private static class Station {
        volatile String city;
        // null = todavía no se sabe qué tiene guardado API_Central (WM_W recién arrancado)
        volatile Boolean alertActive = null;
        volatile double lastTemp = Double.NaN;
        volatile String lastCondition = "-";
        volatile boolean climaCaido = false;
        Station(String city) { this.city = city; }
    }

    private static final Map<String, Station> stations = new ConcurrentHashMap<>();
    private static volatile long fileStamp = -1;
    private static CentralNotifier notifier;

    private static final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).build();

    // ================= MAIN =================
    public static void main(String[] args) {
        if (apiKey().isEmpty()) {
            System.err.println("Falta la clave de OpenWeather: use la opción 4 del menú, escríbala en " + KEY_FILE + " o defina OWM_API_KEY");
        }
        notifier = new ApiNotifier(env("API_URL", "http://localhost:8081"), env("API_CENTRAL_KEY", ""));
        loadFile();
        log("WM_W iniciado | ciudades=" + stations.size());

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "weather-poller");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try { cycle(); } catch (Throwable t) { log("ERROR en ciclo: " + t); }
        }, 0, PERIOD_SECONDS, TimeUnit.SECONDS);

        menu();
        scheduler.shutdownNow();
        log("WM_W finalizado");
    }

    // ================= CICLO DE CONSULTA =================
    private static void cycle() {
        reloadFileIfChanged();
        for (Map.Entry<String, Station> e : stations.entrySet()) {
            String wsId = e.getKey();
            Station st = e.getValue();
            String city = st.city;
            try {
                String json = fetchWeather(city);
                if (json == null) {
                    avisarClimaCaido(wsId, st);
                    continue;
                }
                if (st.climaCaido) {
                    st.climaCaido = false;
                    String msg = "Conexión con OpenWeather recuperada para " + wsId + " (" + city + ").";
                    log(msg);
                    notifier.recuperado(msg);
                }

                double temp = parseTemp(json);
                String cond = parseCondition(json);
                boolean raining = cond.equals("Rain") || cond.equals("Drizzle")
                        || cond.equals("Thunderstorm") || json.contains("\"rain\"");
                boolean freezing = temp < FREEZE_THRESHOLD_C;
                boolean bad = raining || freezing;

                st.lastTemp = temp;
                st.lastCondition = cond;
                notifier.weather(wsId, city, temp, cond, bad);

                if (bad && !Boolean.TRUE.equals(st.alertActive)) {
                    String reason = freezing && raining ? "HELADA+LLUVIA" : freezing ? "HELADA" : "LLUVIA";
                    if (notifier.alert(wsId, city, temp, cond, reason)) {
                        st.alertActive = true;
                        log("ALERTA " + reason + " " + wsId + " (" + city + ", " + temp + "ºC, " + cond + ")");
                    } else {
                        log("Central rechazó/no recibió ALERTA de " + wsId + "; se reintentará");
                    }
                } else if (!bad && !Boolean.FALSE.equals(st.alertActive)) {
                    if (notifier.cancel(wsId, city, temp, cond)) {
                        if (Boolean.TRUE.equals(st.alertActive)) {
                            log("CANCELACION alerta " + wsId + " (" + city + ", " + temp + "ºC, " + cond + ")");
                        }
                        st.alertActive = false;
                    } else {
                        log("Central rechazó/no recibió CANCELACION de " + wsId + "; se reintentará");
                    }
                }
            } catch (IOException ex) {
                // sin conexión con OpenWeather
                avisarClimaCaido(wsId, st);
            } catch (Exception ex) {
                log("Error procesando " + wsId + " (" + city + "): " + ex.getMessage());
            }
        }
    }

    /** Avisa una sola vez, hasta que vuelva el clima, de que no se puede consultar OpenWeather. */
    private static void avisarClimaCaido(String wsId, Station st) {
        if (st.climaCaido) return;
        st.climaCaido = true;
        String msg = "Imposible acceder al clima de " + wsId + " (" + st.city + "). Conexión con OpenWeather no disponible.";
        log(msg);
        notifier.error(msg);
    }

    // ================= OPENWEATHER (API REST) =================
    /** Devuelve el JSON o null si hubo error (ya logueado). units=metric -> temp en ºC. */
    private static String fetchWeather(String city) throws IOException, InterruptedException {
        String url = "https://api.openweathermap.org/data/2.5/weather?q=" + enc(city)
                + "&units=metric&appid=" + enc(apiKey());
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> resp = http.send(req, BodyHandlers.ofString());
        if (resp.statusCode() == 200) return resp.body();
        log("OpenWeather HTTP " + resp.statusCode() + " para '" + city + "'"
                + (resp.statusCode() == 404 ? " (ciudad no encontrada)" : "")
                + (resp.statusCode() == 401 ? " (API key inválida o aún no activada)" : ""));
        return null;
    }

    // se lee en cada consulta, así un cambio de clave no necesita reiniciar
    private static String apiKey() {
        try {
            if (Files.exists(KEY_FILE)) {
                String k = Files.readString(KEY_FILE).trim();
                if (!k.isEmpty()) return k;
            }
        } catch (IOException e) {
            log("No se pudo leer " + KEY_FILE + ": " + e.getMessage());
        }
        return env("OWM_API_KEY", "").trim();
    }

    private static final Pattern TEMP = Pattern.compile("\"temp\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)");
    private static final Pattern COND = Pattern.compile(
            "\"weather\"\\s*:\\s*\\[\\s*\\{.*?\"main\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);

    private static double parseTemp(String json) {
        Matcher m = TEMP.matcher(json); // "temp" entre comillas: no casa con temp_min/temp_max
        if (m.find()) return Double.parseDouble(m.group(1));
        throw new IllegalStateException("JSON sin main.temp");
    }

    private static String parseCondition(String json) {
        Matcher m = COND.matcher(json);
        return m.find() ? m.group(1) : "Unknown";
    }

    // ================= CIUDADES (fichero + menú) =================
    private static synchronized void loadFile() {
        try {
            if (!Files.exists(CITIES_FILE)) {
                Files.writeString(CITIES_FILE, "# WS_ID=Ciudad\nWS-01=Alicante\nWS-02=Madrid\n");
            }
            Map<String, String> parsed = new ConcurrentHashMap<>();
            for (String line : Files.readAllLines(CITIES_FILE, StandardCharsets.UTF_8)) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                int i = line.indexOf('=');
                if (i < 1) continue;
                String id = line.substring(0, i).trim();
                String city = line.substring(i + 1).trim();
                if (!id.isEmpty() && !city.isEmpty()) parsed.put(id, city);
            }
            for (Map.Entry<String, String> e : parsed.entrySet()) {
                Station st = stations.get(e.getKey());
                if (st == null) {
                    stations.put(e.getKey(), new Station(e.getValue()));
                    log("Ciudad añadida: " + e.getKey() + " -> " + e.getValue());
                } else if (!st.city.equals(e.getValue())) {
                    log("Ciudad cambiada: " + e.getKey() + " " + st.city + " -> " + e.getValue());
                    st.city = e.getValue();
                }
            }
            for (String id : new ArrayList<>(stations.keySet())) {
                if (!parsed.containsKey(id)) removeStation(id);
            }
            fileStamp = Files.getLastModifiedTime(CITIES_FILE).toMillis();
        } catch (IOException e) {
            log("Error leyendo " + CITIES_FILE + ": " + e.getMessage());
        }
    }

    private static void reloadFileIfChanged() {
        try {
            long t = Files.getLastModifiedTime(CITIES_FILE).toMillis();
            if (t != fileStamp) {
                log("cities.txt modificado -> recargando");
                loadFile();
            }
        } catch (IOException ignored) { }
    }

    private static synchronized void saveFile() {
        try {
            StringBuilder sb = new StringBuilder("# WS_ID=Ciudad\n");
            stations.forEach((id, st) -> sb.append(id).append('=').append(st.city).append('\n'));
            Files.writeString(CITIES_FILE, sb.toString(), StandardCharsets.UTF_8);
            fileStamp = Files.getLastModifiedTime(CITIES_FILE).toMillis();
        } catch (IOException e) {
            log("Error guardando " + CITIES_FILE + ": " + e.getMessage());
        }
    }

    /** Si la WS tenía alerta activa, se cancela para que no quede bloqueada en la Central. */
    private static void removeStation(String id) {
        Station st = stations.remove(id);
        if (st != null && !Boolean.FALSE.equals(st.alertActive)) {
            notifier.cancel(id, st.city, st.lastTemp, st.lastCondition);
        }
        log("Ciudad eliminada: " + id);
    }

    // ================= MENU =================
    private static void menu() {
        Scanner sc = new Scanner(System.in);
        while (true) {
            System.out.println("\n=== WM_W - Weather Control Office ===");
            System.out.println("1) Listar estaciones / clima actual");
            System.out.println("2) Añadir o cambiar ciudad de una WS");
            System.out.println("3) Eliminar WS");
            System.out.println("4) Cambiar la clave de OpenWeather");
            System.out.println("0) Salir");
            System.out.print("> ");
            if (!sc.hasNextLine()) return;
            switch (sc.nextLine().trim()) {
                case "1":
                    if (stations.isEmpty()) System.out.println("(sin estaciones)");
                    stations.forEach((id, st) -> System.out.printf("%-8s %-20s %6s ºC  %-12s %s%n",
                            id, st.city,
                            Double.isNaN(st.lastTemp) ? "-" : String.format("%.1f", st.lastTemp),
                            st.lastCondition, Boolean.TRUE.equals(st.alertActive) ? "[ALERTA]" : "[OK]"));
                    break;
                case "2": {
                    System.out.print("ID de la WS: ");
                    String id = sc.nextLine().trim();
                    System.out.print("Ciudad (ej. Oslo o Alicante,ES): ");
                    String city = sc.nextLine().trim();
                    if (id.isEmpty() || city.isEmpty()) { System.out.println("Datos vacíos."); break; }
                    Station st = stations.get(id);
                    if (st == null) stations.put(id, new Station(city)); else st.city = city;
                    saveFile();
                    log("Menú: " + id + " -> " + city + " (efectivo en el próximo ciclo)");
                    break;
                }
                case "3": {
                    System.out.print("ID de la WS: ");
                    String id = sc.nextLine().trim();
                    if (stations.containsKey(id)) { removeStation(id); saveFile(); }
                    else System.out.println("No existe.");
                    break;
                }
                case "4": {
                    System.out.print("Nueva clave de OpenWeather: ");
                    String clave = sc.nextLine().trim();
                    if (clave.isEmpty()) { System.out.println("Datos vacíos."); break; }
                    try {
                        Files.writeString(KEY_FILE, clave);
                        log("Clave de OpenWeather guardada (efectiva en el próximo ciclo)");
                    } catch (IOException e) {
                        log("No se pudo guardar la clave: " + e.getMessage());
                    }
                    break;
                }
                case "0": return;
                default: System.out.println("Opción no válida.");
            }
        }
    }

    // ================= UTILIDADES =================
    private static void log(String msg) {
        System.out.println("[" + LocalDateTime.now().format(TS) + "] " + msg);
    }

    private static String env(String k, String def) {
        String v = System.getenv(k);
        return (v == null || v.isBlank()) ? def : v;
    }

    private static String enc(String s) { return URLEncoder.encode(s, StandardCharsets.UTF_8); }

    private static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "\\\""); }
}
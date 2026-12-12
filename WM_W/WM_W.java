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
    }

    /** Implementación provisional: solo escribe en consola. Sustitúyela por tu cliente REST. */
    static class LogNotifier implements CentralNotifier {
        public void weather(String w, String c, double t, String cond, boolean adv) { }
        public boolean alert(String w, String c, double t, String cond, String r) {
            log("[notifier] ALERTA " + r + " " + w + " " + c + " " + t + "ºC " + cond); return true;
        }
        public boolean cancel(String w, String c, double t, String cond) {
            log("[notifier] CANCELACION " + w + " " + c + " " + t + "ºC " + cond); return true;
        }
    }

    /**
     * Cliente REST hacia API_Central. Se activa con la variable CENTRAL_URL (ej. https://api-central.up.railway.app).
     * RUTAS PROVISIONALES: acordarlas con quien hizo API_Central y ajustarlas aquí.
     *   PUT    {CENTRAL_URL}/api/weather/{wsId}          clima actual (informativo, Dashboard)
     *   PUT    {CENTRAL_URL}/api/weather/{wsId}/alert    alerta climática (parar la WS)
     *   DELETE {CENTRAL_URL}/api/weather/{wsId}/alert    cancelación de la alerta (restaurar la WS)
     * Cuerpo JSON: {"wsId","city","tempC","condition","adverse"|"reason"}. Éxito = respuesta 2xx.
     */
    static class RestNotifier implements CentralNotifier {
        private final String base;
        RestNotifier(String base) { this.base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base; }

        public void weather(String w, String c, double t, String cond, boolean adv) {
            send("PUT", "/api/weather/" + enc(w), json(w, c, t, cond, "\"adverse\":" + adv));
        }
        public boolean alert(String w, String c, double t, String cond, String r) {
            return send("PUT", "/api/weather/" + enc(w) + "/alert", json(w, c, t, cond, "\"reason\":\"" + r + "\""));
        }
        public boolean cancel(String w, String c, double t, String cond) {
            return send("DELETE", "/api/weather/" + enc(w) + "/alert", json(w, c, t, cond, "\"cancel\":true"));
        }

        private static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "\\\""); }
        private static String json(String w, String c, double t, String cond, String extra) {
            return "{\"wsId\":\"" + esc(w) + "\",\"city\":\"" + esc(c) + "\",\"tempC\":"
                    + (Double.isNaN(t) ? "null" : Double.toString(t))
                    + ",\"condition\":\"" + esc(cond) + "\"," + extra + "}";
        }
        private boolean send(String method, String path, String body) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
                        .timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
                int code = http.send(req, BodyHandlers.ofString()).statusCode();
                if (code / 100 == 2) return true;
                log("API_Central respondió HTTP " + code + " a " + method + " " + path);
            } catch (Exception e) {
                log("No se pudo contactar con API_Central (" + method + " " + path + "): " + e.getMessage());
            }
            return false;
        }
    }

    // ---------- Configuración ----------
    private static final String API_KEY = System.getenv("OWM_API_KEY");
    private static final Path CITIES_FILE = Paths.get(env("CITIES_FILE", "cities.txt"));
    private static final long PERIOD_SECONDS = 4;
    private static final double FREEZE_THRESHOLD_C = 0.0;
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // ---------- Estado ----------
    private static class Station {
        volatile String city;
        volatile boolean alertActive = false;
        volatile double lastTemp = Double.NaN;
        volatile String lastCondition = "-";
        Station(String city) { this.city = city; }
    }

    private static final Map<String, Station> stations = new ConcurrentHashMap<>();
    private static volatile long fileStamp = -1;
    private static CentralNotifier notifier;

    private static final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).build();

    // ================= MAIN =================
    public static void main(String[] args) {
        if (API_KEY == null || API_KEY.isBlank()) {
            System.err.println("Falta la variable de entorno OWM_API_KEY (tu API key de OpenWeather)");
            System.exit(1);
        }
        String centralUrl = env("CENTRAL_URL", "");
        if (centralUrl.isEmpty()) {
            notifier = new LogNotifier();   // sin CENTRAL_URL: solo consola
            log("CENTRAL_URL no definida: las alertas solo se escriben en consola");
        } else {
            notifier = new RestNotifier(centralUrl);
            log("Notificando a API_Central en " + centralUrl);
        }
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
                if (json == null) continue;

                double temp = parseTemp(json);
                String cond = parseCondition(json);
                boolean raining = cond.equals("Rain") || cond.equals("Drizzle")
                        || cond.equals("Thunderstorm") || json.contains("\"rain\"");
                boolean freezing = temp < FREEZE_THRESHOLD_C;
                boolean bad = raining || freezing;

                st.lastTemp = temp;
                st.lastCondition = cond;
                notifier.weather(wsId, city, temp, cond, bad);

                if (bad && !st.alertActive) {
                    String reason = freezing && raining ? "HELADA+LLUVIA" : freezing ? "HELADA" : "LLUVIA";
                    if (notifier.alert(wsId, city, temp, cond, reason)) {
                        st.alertActive = true;
                        log("ALERTA " + reason + " " + wsId + " (" + city + ", " + temp + "ºC, " + cond + ")");
                    } else {
                        log("Central rechazó/no recibió ALERTA de " + wsId + "; se reintentará");
                    }
                } else if (!bad && st.alertActive) {
                    if (notifier.cancel(wsId, city, temp, cond)) {
                        st.alertActive = false;
                        log("CANCELACION alerta " + wsId + " (" + city + ", " + temp + "ºC, " + cond + ")");
                    } else {
                        log("Central rechazó/no recibió CANCELACION de " + wsId + "; se reintentará");
                    }
                }
            } catch (Exception ex) {
                log("Error procesando " + wsId + " (" + city + "): " + ex.getMessage());
            }
        }
    }

    // ================= OPENWEATHER (API REST) =================
    /** Devuelve el JSON o null si hubo error (ya logueado). units=metric -> temp en ºC. */
    private static String fetchWeather(String city) throws IOException, InterruptedException {
        String url = "https://api.openweathermap.org/data/2.5/weather?q=" + enc(city)
                + "&units=metric&appid=" + enc(API_KEY);
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> resp = http.send(req, BodyHandlers.ofString());
        if (resp.statusCode() == 200) return resp.body();
        log("OpenWeather HTTP " + resp.statusCode() + " para '" + city + "'"
                + (resp.statusCode() == 404 ? " (ciudad no encontrada)" : "")
                + (resp.statusCode() == 401 ? " (API key inválida o aún no activada)" : ""));
        return null;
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
                Files.writeString(CITIES_FILE, "# WS_ID=Ciudad\nWS-01=Alicante,ES\nWS-02=Madrid,ES\n");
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
        if (st != null && st.alertActive) {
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
            System.out.println("0) Salir");
            System.out.print("> ");
            if (!sc.hasNextLine()) return;
            switch (sc.nextLine().trim()) {
                case "1":
                    if (stations.isEmpty()) System.out.println("(sin estaciones)");
                    stations.forEach((id, st) -> System.out.printf("%-8s %-20s %6s ºC  %-12s %s%n",
                            id, st.city,
                            Double.isNaN(st.lastTemp) ? "-" : String.format("%.1f", st.lastTemp),
                            st.lastCondition, st.alertActive ? "[ALERTA]" : "[OK]"));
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
}
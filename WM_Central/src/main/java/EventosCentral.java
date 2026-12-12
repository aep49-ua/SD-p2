import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class EventosCentral {

    // solo se guardan los últimos 100 mensajes
    private static final int MAX = 100;
    private static final LinkedList<String> mensajes = new LinkedList<>();
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss");

    // última IP conocida de cada estación y operario, para que la auditoría diga desde dónde
    private static final Map<String, String> ips = new ConcurrentHashMap<>();
    private static final Pattern ID = Pattern.compile("\\b(WS|FO)-\\w+");

    public static void recordarIp(String id, String ip) {
        ips.put(id, ip);
    }

    // las IPs de las estaciones y operarios que aparecen en el evento, o null si no se conoce ninguna
    private static String ipsDe(String texto) {
        StringBuilder sb = new StringBuilder();
        Matcher m = ID.matcher(texto);
        while (m.find()) {
            String ip = ips.get(m.group());
            if (ip != null && sb.indexOf(m.group() + "=") < 0) {
                sb.append(sb.length() > 0 ? ", " : "").append(m.group()).append('=').append(ip);
            }
        }
        return sb.length() > 0 ? sb.toString() : null;
    }

    // evento con todos los datos de auditoría: desde qué IP, quién lo provoca, qué acción y su descripción
    // se guarda en la tabla auditoria (así lo ve también el Front por API_Central) y en la lista del panel de Central
    public static void auditar(String ip, String actor, String accion, String descripcion) {
        guardarEnLista(accion.equals("EVENTO") ? descripcion : "[" + accion + "] " + descripcion);
        // si no llega la IP (o el evento viene por Kafka) se busca la de los implicados
        if (ip == null || ip.equals("kafka")) {
            ip = ipsDe(actor + " " + descripcion);
        }
        try (java.sql.Connection con = DatabaseInitializer.conectar();
             java.sql.PreparedStatement ps = con.prepareStatement(
                     "INSERT INTO auditoria (ip_origen, actor, accion, descripcion) VALUES (?, ?, ?, ?)")) {
            ps.setString(1, ip);
            ps.setString(2, actor);
            ps.setString(3, accion);
            ps.setString(4, descripcion);
            ps.executeUpdate();
        } catch (Exception e) {
            System.err.println("[Auditoría] No se pudo guardar el evento: " + e.getMessage());
        }
    }

    // Central apunta cada pocos segundos que sigue viva; si deja de hacerlo el Front lo avisa
    public static void latido() {
        try (java.sql.Connection con = DatabaseInitializer.conectar();
             java.sql.PreparedStatement ps = con.prepareStatement(
                     "INSERT INTO latido (id, fecha) VALUES (1, datetime('now')) ON CONFLICT(id) DO UPDATE SET fecha = excluded.fecha")) {
            ps.executeUpdate();
        } catch (Exception e) {
            System.err.println("[Central] No se pudo guardar el latido: " + e.getMessage());
        }
    }

    // solo al panel, para lo que otro módulo ya ha anotado en la auditoría
    public static void mostrar(String mensaje) {
        guardarEnLista(mensaje);
    }

    // evento normal de Central: va a la lista y a la auditoría
    public static void add(String mensaje) {
        auditar(null, "CENTRAL", "EVENTO", mensaje);
    }

    // el más reciente va primero; es synchronized porque lo llaman varios hilos
    private static synchronized void guardarEnLista(String mensaje) {
        mensajes.addFirst("[" + LocalTime.now().format(HORA) + "] " + mensaje);
        while (mensajes.size() > MAX) {
            mensajes.removeLast();
        }
    }

    // devuelve una copia para que el panel la lea sin problemas
    public static synchronized List<String> ultimos() {
        return new ArrayList<>(mensajes);
    }
}

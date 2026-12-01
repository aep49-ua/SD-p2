import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ApiDAO {

    // ejecuta un SELECT y devuelve cada fila como mapa columna -> valor, listo para pasarlo a JSON
    private static List<Map<String, Object>> consultar(String nombre, String sql, Object... parametros) throws Exception {
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            for (int i = 0; i < parametros.length; i++) {
                pstmt.setObject(i + 1, parametros[i]);
            }
            try (ResultSet rs = pstmt.executeQuery()) {
                ResultSetMetaData meta = rs.getMetaData();
                while (rs.next()) {
                    Map<String, Object> fila = new LinkedHashMap<>();
                    for (int i = 1; i <= meta.getColumnCount(); i++) {
                        fila.put(meta.getColumnLabel(i), rs.getObject(i));
                    }
                    lista.add(fila);
                }
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (" + nombre + "): " + ex.getMessage());
        }
        return lista;
    }

    // ejecuta un INSERT, UPDATE o DELETE y devuelve cuántas filas ha tocado
    private static int actualizar(String nombre, String sql, Object... parametros) throws Exception {
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            for (int i = 0; i < parametros.length; i++) {
                pstmt.setObject(i + 1, parametros[i]);
            }
            return pstmt.executeUpdate();
        } catch (SQLException ex) {
            throw new Exception("Error BD (" + nombre + "): " + ex.getMessage());
        }
    }

    // si la BD responde, para el /salud
    public static boolean comprobarBD() {
        try {
            consultar("comprobarBD", "SELECT 1");
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static final String ESTACIONES =
            "SELECT e.id, e.ubicacion, e.estado, e.caudal_litros_min AS caudal, e.volumen_acumulado_litros AS volumen, " +
            "e.id_operario_actual AS operario, e.fuera_servicio, e.ultima_conexion, " +
            "(SELECT a.motivo FROM alertas a WHERE a.id_estacion = e.id AND a.fecha_fin IS NULL) AS alerta_clima " +
            "FROM estaciones e";

    // todas las estaciones, con el motivo de la alerta climática si tienen una activa
    public static List<Map<String, Object>> listarEstaciones() throws Exception {
        return consultar("listarEstaciones", ESTACIONES + " ORDER BY e.id");
    }

    // una estación por su id; null si no existe
    public static Map<String, Object> obtenerEstacion(String idEstacion) throws Exception {
        List<Map<String, Object>> lista = consultar("obtenerEstacion", ESTACIONES + " WHERE e.id = ?", idEstacion);
        return lista.isEmpty() ? null : lista.get(0);
    }

    public static boolean estacionExiste(String idEstacion) throws Exception {
        return !consultar("estacionExiste", "SELECT 1 FROM estaciones WHERE id = ?", idEstacion).isEmpty();
    }

    // solo los operarios de campo (FO-xx), con la estación donde están regando ahora, si la hay
    public static List<Map<String, Object>> listarOperarios() throws Exception {
        String sql = "SELECT o.id, o.nombre, o.activo, " +
                     "(SELECT group_concat(e.id) FROM estaciones e WHERE e.id_operario_actual = o.id AND e.estado = 'REGANDO') AS estacion_actual " +
                     "FROM operarios o WHERE o.id LIKE 'FO-%' ORDER BY o.id";
        return consultar("listarOperarios", sql);
    }

    // riegos en curso: los del histórico que todavía no tienen fecha_fin
    public static List<Map<String, Object>> listarRiegosEnCurso() throws Exception {
        String sql = "SELECT h.id, h.id_estacion AS estacion, h.id_operario AS operario, h.fecha_inicio, " +
                     "e.caudal_litros_min AS caudal, e.volumen_acumulado_litros AS volumen " +
                     "FROM historico_riegos h JOIN estaciones e ON e.id = h.id_estacion " +
                     "WHERE h.fecha_fin IS NULL ORDER BY h.id";
        return consultar("listarRiegosEnCurso", sql);
    }

    private static final String ALERTAS =
            "SELECT id, id_estacion AS estacion, motivo, temperatura, fecha_inicio FROM alertas WHERE fecha_fin IS NULL";

    public static List<Map<String, Object>> listarAlertasActivas() throws Exception {
        return consultar("listarAlertasActivas", ALERTAS + " ORDER BY id");
    }

    // la alerta activa de una estación; null si no tiene
    public static Map<String, Object> obtenerAlertaActiva(String idEstacion) throws Exception {
        List<Map<String, Object>> lista = consultar("obtenerAlertaActiva", ALERTAS + " AND id_estacion = ? ORDER BY id DESC LIMIT 1", idEstacion);
        return lista.isEmpty() ? null : lista.get(0);
    }

    // abre una alerta nueva, sin fecha_fin hasta que WM_W la cancele
    public static void abrirAlerta(String idEstacion, String motivo, Double temperatura) throws Exception {
        actualizar("abrirAlerta", "INSERT INTO alertas (id_estacion, motivo, temperatura) VALUES (?, ?, ?)",
                   idEstacion, motivo, temperatura);
    }

    // cierra la alerta activa; false si la estación no tenía ninguna
    public static boolean cerrarAlerta(String idEstacion) throws Exception {
        return actualizar("cerrarAlerta", "UPDATE alertas SET fecha_fin = CURRENT_TIMESTAMP WHERE id_estacion = ? AND fecha_fin IS NULL",
                          idEstacion) > 0;
    }

    // guarda el último clima de la estación; si ya había uno lo sustituye
    public static void guardarClima(String idEstacion, String ciudad, double temperatura, String descripcion, boolean lluvia) throws Exception {
        String sql = "INSERT INTO clima (id_estacion, ciudad, temperatura, descripcion, lluvia, ultima_actualizacion) " +
                     "VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP) " +
                     "ON CONFLICT(id_estacion) DO UPDATE SET ciudad = excluded.ciudad, temperatura = excluded.temperatura, " +
                     "descripcion = excluded.descripcion, lluvia = excluded.lluvia, ultima_actualizacion = CURRENT_TIMESTAMP";
        actualizar("guardarClima", sql, idEstacion, ciudad, temperatura, descripcion, lluvia ? 1 : 0);
    }

    public static List<Map<String, Object>> listarClima() throws Exception {
        return consultar("listarClima", "SELECT id_estacion AS estacion, ciudad, temperatura, descripcion, lluvia, ultima_actualizacion FROM clima ORDER BY id_estacion");
    }

    // el clima de una estación; null si WM_W todavía no ha mandado ninguno
    public static Map<String, Object> obtenerClima(String idEstacion) throws Exception {
        List<Map<String, Object>> lista = consultar("obtenerClima",
                "SELECT id_estacion AS estacion, ciudad, temperatura, descripcion, lluvia, ultima_actualizacion FROM clima WHERE id_estacion = ?", idEstacion);
        return lista.isEmpty() ? null : lista.get(0);
    }

    // anota un evento en la auditoría; si falla solo se avisa por pantalla, para que no tire abajo la petición
    public static void registrarEvento(String ip, String actor, String accion, String descripcion) {
        try {
            actualizar("registrarEvento", "INSERT INTO auditoria (ip_origen, actor, accion, descripcion) VALUES (?, ?, ?, ?)",
                       ip, actor, accion, descripcion);
        } catch (Exception e) {
            System.err.println("[API] No se pudo registrar el evento de auditoría: " + e.getMessage());
        }
    }

    // los últimos eventos de auditoría, el más reciente primero
    public static List<Map<String, Object>> listarEventos(int limite) throws Exception {
        return consultar("listarEventos", "SELECT id, fecha, ip_origen, actor, accion, descripcion FROM auditoria ORDER BY id DESC LIMIT ?", limite);
    }
}

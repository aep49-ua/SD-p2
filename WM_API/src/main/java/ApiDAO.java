import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ApiDAO {

    // si la BD responde, para el /salud
    public static boolean comprobarBD() {
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement("SELECT 1");
             ResultSet rs = pstmt.executeQuery()) {
            return rs.next();
        } catch (SQLException ex) {
            return false;
        }
    }

    // si Central ha dado señales en los últimos 10 s
    public static boolean centralViva() {
        String sql = "SELECT 1 FROM latido WHERE fecha >= datetime('now', '-10 seconds')";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            return rs.next();
        } catch (SQLException ex) {
            return false;
        }
    }

    // todas las estaciones, con si están registradas en WM_Registry y el motivo de la alerta climática si tienen una activa
    public static List<Map<String, Object>> listarEstaciones() throws Exception {
        String sql = "SELECT e.id, e.ubicacion, e.estado, e.caudal_litros_min, e.volumen_acumulado_litros, " +
                     "e.id_operario_actual, e.fuera_servicio, e.ultima_conexion, " +
                     "e.registrada, (e.credencial_hash IS NOT NULL), (e.clave_cifrado IS NOT NULL), " +
                     "(SELECT a.motivo FROM alertas a WHERE a.id_estacion = e.id AND a.fecha_fin IS NULL) " +
                     "FROM estaciones e ORDER BY e.id";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> estacion = new LinkedHashMap<>();
                estacion.put("id", rs.getString(1));
                estacion.put("ubicacion", rs.getString(2));
                estacion.put("estado", rs.getString(3));
                estacion.put("caudal", rs.getDouble(4));
                estacion.put("volumen", rs.getDouble(5));
                estacion.put("operario", rs.getString(6));
                estacion.put("fuera_servicio", rs.getInt(7));
                estacion.put("ultima_conexion", rs.getString(8));
                // lo que rellena WM_Registry; de la credencial solo se dice si existe, nunca se devuelve
                estacion.put("registrada", rs.getInt(9) == 1);
                estacion.put("tiene_token", rs.getInt(10) == 1);
                // igual con la clave de cifrado que le entrega Central al autenticarse: solo se dice si la tiene
                estacion.put("tiene_clave", rs.getInt(11) == 1);
                estacion.put("alerta_clima", rs.getString(12));
                lista.add(estacion);
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarEstaciones): " + ex.getMessage());
        }
        return lista;
    }

    // una estación por su id; null si no existe
    public static Map<String, Object> obtenerEstacion(String idEstacion) throws Exception {
        for (Map<String, Object> estacion : listarEstaciones()) {
            if (estacion.get("id").equals(idEstacion)) {
                return estacion;
            }
        }
        return null;
    }

    public static boolean estacionExiste(String idEstacion) throws Exception {
        String sql = "SELECT 1 FROM estaciones WHERE id = ?";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setString(1, idEstacion);
            try (ResultSet rs = pstmt.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (estacionExiste): " + ex.getMessage());
        }
    }

    // solo los operarios de campo (FO-xx), con la estación donde están regando ahora, si la hay
    public static List<Map<String, Object>> listarOperarios() throws Exception {
        String sql = "SELECT o.id, o.nombre, o.activo, " +
                     "(SELECT group_concat(e.id) FROM estaciones e WHERE e.id_operario_actual = o.id AND e.estado = 'REGANDO') " +
                     "FROM operarios o WHERE o.id LIKE 'FO-%' ORDER BY o.id";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> operario = new LinkedHashMap<>();
                operario.put("id", rs.getString(1));
                operario.put("nombre", rs.getString(2));
                operario.put("activo", rs.getInt(3));
                operario.put("estacion_actual", rs.getString(4));
                lista.add(operario);
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarOperarios): " + ex.getMessage());
        }
        return lista;
    }

    // riegos en curso: los del histórico que todavía no tienen fecha_fin
    public static List<Map<String, Object>> listarRiegosEnCurso() throws Exception {
        String sql = "SELECT h.id, h.id_estacion, h.id_operario, h.fecha_inicio, e.caudal_litros_min, e.volumen_acumulado_litros " +
                     "FROM historico_riegos h JOIN estaciones e ON e.id = h.id_estacion " +
                     "WHERE h.fecha_fin IS NULL ORDER BY h.id";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> riego = new LinkedHashMap<>();
                riego.put("id", rs.getInt(1));
                riego.put("estacion", rs.getString(2));
                riego.put("operario", rs.getString(3));
                riego.put("fecha_inicio", rs.getString(4));
                riego.put("caudal", rs.getDouble(5));
                riego.put("volumen", rs.getDouble(6));
                lista.add(riego);
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarRiegosEnCurso): " + ex.getMessage());
        }
        return lista;
    }

    // alertas activas: las que todavía no tienen fecha_fin
    public static List<Map<String, Object>> listarAlertasActivas() throws Exception {
        String sql = "SELECT id, id_estacion, motivo, temperatura, fecha_inicio FROM alertas WHERE fecha_fin IS NULL ORDER BY id";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> alerta = new LinkedHashMap<>();
                alerta.put("id", rs.getInt(1));
                alerta.put("estacion", rs.getString(2));
                alerta.put("motivo", rs.getString(3));
                alerta.put("temperatura", rs.getDouble(4));
                alerta.put("fecha_inicio", rs.getString(5));
                lista.add(alerta);
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarAlertasActivas): " + ex.getMessage());
        }
        return lista;
    }

    // la alerta activa de una estación; null si no tiene
    public static Map<String, Object> obtenerAlertaActiva(String idEstacion) throws Exception {
        for (Map<String, Object> alerta : listarAlertasActivas()) {
            if (alerta.get("estacion").equals(idEstacion)) {
                return alerta;
            }
        }
        return null;
    }

    // abre una alerta nueva, sin fecha_fin hasta que WM_W la cancele
    public static void abrirAlerta(String idEstacion, String motivo, double temperatura) throws Exception {
        String sql = "INSERT INTO alertas (id_estacion, motivo, temperatura) VALUES (?, ?, ?)";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setString(1, idEstacion);
            pstmt.setString(2, motivo);
            pstmt.setDouble(3, temperatura);
            pstmt.executeUpdate();
        } catch (SQLException ex) {
            throw new Exception("Error BD (abrirAlerta): " + ex.getMessage());
        }
    }

    // cierra la alerta activa de la estación poniéndole fecha_fin
    public static void cerrarAlerta(String idEstacion) throws Exception {
        String sql = "UPDATE alertas SET fecha_fin = CURRENT_TIMESTAMP WHERE id_estacion = ? AND fecha_fin IS NULL";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setString(1, idEstacion);
            pstmt.executeUpdate();
        } catch (SQLException ex) {
            throw new Exception("Error BD (cerrarAlerta): " + ex.getMessage());
        }
    }

    // guarda el último clima de la estación; si ya había uno lo sustituye (UPSERT, como en registrarOAltaEstacion de Central)
    public static void guardarClima(String idEstacion, String ciudad, double temperatura, String descripcion, boolean lluvia) throws Exception {
        String sql = "INSERT INTO clima (id_estacion, ciudad, temperatura, descripcion, lluvia, ultima_actualizacion) " +
                     "VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP) " +
                     "ON CONFLICT(id_estacion) DO UPDATE SET ciudad = excluded.ciudad, temperatura = excluded.temperatura, " +
                     "descripcion = excluded.descripcion, lluvia = excluded.lluvia, ultima_actualizacion = CURRENT_TIMESTAMP";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setString(1, idEstacion);
            pstmt.setString(2, ciudad);
            pstmt.setDouble(3, temperatura);
            pstmt.setString(4, descripcion);
            pstmt.setInt(5, lluvia ? 1 : 0);
            pstmt.executeUpdate();
        } catch (SQLException ex) {
            throw new Exception("Error BD (guardarClima): " + ex.getMessage());
        }
    }

    // el último clima de cada estación
    public static List<Map<String, Object>> listarClima() throws Exception {
        String sql = "SELECT id_estacion, ciudad, temperatura, descripcion, lluvia, ultima_actualizacion FROM clima ORDER BY id_estacion";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql);
             ResultSet rs = pstmt.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> clima = new LinkedHashMap<>();
                clima.put("estacion", rs.getString(1));
                clima.put("ciudad", rs.getString(2));
                clima.put("temperatura", rs.getDouble(3));
                clima.put("descripcion", rs.getString(4));
                clima.put("lluvia", rs.getInt(5) == 1);
                clima.put("ultima_actualizacion", rs.getString(6));
                lista.add(clima);
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarClima): " + ex.getMessage());
        }
        return lista;
    }

    // el clima de una estación; null si WM_W todavía no ha mandado ninguno
    public static Map<String, Object> obtenerClima(String idEstacion) throws Exception {
        for (Map<String, Object> clima : listarClima()) {
            if (clima.get("estacion").equals(idEstacion)) {
                return clima;
            }
        }
        return null;
    }

    // anota un evento en la auditoría; si falla solo se avisa por pantalla, para que no tire abajo la petición
    public static void registrarEvento(String ip, String actor, String accion, String descripcion) {
        String sql = "INSERT INTO auditoria (ip_origen, actor, accion, descripcion) VALUES (?, ?, ?, ?)";
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setString(1, ip);
            pstmt.setString(2, actor);
            pstmt.setString(3, accion);
            pstmt.setString(4, descripcion);
            pstmt.executeUpdate();
        } catch (SQLException ex) {
            System.err.println("[API] No se pudo registrar el evento de auditoría: " + ex.getMessage());
        }
    }

    // los últimos eventos de auditoría, el más reciente primero
    public static List<Map<String, Object>> listarEventos(int limite) throws Exception {
        String sql = "SELECT id, fecha, ip_origen, actor, accion, descripcion FROM auditoria ORDER BY id DESC LIMIT ?";
        List<Map<String, Object>> lista = new ArrayList<>();
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setInt(1, limite);
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> evento = new LinkedHashMap<>();
                    evento.put("id", rs.getInt(1));
                    evento.put("fecha", rs.getString(2));
                    evento.put("ip_origen", rs.getString(3));
                    evento.put("actor", rs.getString(4));
                    evento.put("accion", rs.getString(5));
                    evento.put("descripcion", rs.getString(6));
                    lista.add(evento);
                }
            }
        } catch (SQLException ex) {
            throw new Exception("Error BD (listarEventos): " + ex.getMessage());
        }
        return lista;
    }
}

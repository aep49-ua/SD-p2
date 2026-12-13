package wm.registry;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import jakarta.servlet.http.HttpServletRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.sql.*;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * WM_Registry: API REST (sobre HTTPS con autenticación mutua) para el alta, baja,
 * consulta, renovación de credencial y autenticación de Watering Stations.
 *
 * - La estación se identifica por la huella SHA-256 de su certificado cliente (mTLS).
 * - La credencial se devuelve UNA sola vez en claro; en BD solo se guarda su hash.
 */
@SpringBootApplication
@RestController
@RequestMapping("/api/registry")
public class WM_Registry {

    // MISMA base de datos que WM_Central (riego_central.db); misma variable DB_PATH que DatabaseInitializer
    private static final String DB = "jdbc:sqlite:" +
            (System.getenv("DB_PATH") != null ? System.getenv("DB_PATH") : "riego_central.db");

    private final SecureRandom random = new SecureRandom();

    private static Connection conectar() throws SQLException {
        Connection con = DriverManager.getConnection(DB);
        try (Statement st = con.createStatement()) {
            st.execute("PRAGMA busy_timeout = 5000;");
        }
        return con;
    }

    // ---------- utilidades ----------

    private String obtenerHuella(HttpServletRequest request) throws Exception {
        X509Certificate[] certs = (X509Certificate[]) request.getAttribute(
                "jakarta.servlet.request.X509Certificate");
        if (certs == null || certs.length == 0) {
            throw new SecurityException("Certificado cliente no presentado");
        }
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(certs[0].getEncoded());
        return Base64.getEncoder().encodeToString(hash);
    }

    // nombre (CN=WS-xx) del certificado cliente; llamar después de obtenerHuella, que comprueba que lo hay
    private String nombreCertificado(HttpServletRequest request) {
        X509Certificate[] certs = (X509Certificate[]) request.getAttribute(
                "jakarta.servlet.request.X509Certificate");
        return certs[0].getSubjectX500Principal().getName();
    }

    private String generarCredencial() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private String calcularHash(String valor) throws Exception {
        byte[] hash = MessageDigest.getInstance("SHA-256")
                .digest(valor.getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(hash);
    }

    // se muestra por pantalla y se guarda en la misma tabla de auditoría que usa Central
    private void log(HttpServletRequest request, String accion, String id, String descripcion) {
        String ip = request == null ? null : request.getRemoteAddr();
        System.out.println("[REGISTRY " + java.time.LocalDateTime.now() + "] " + accion + " id=" + id + " ip=" + ip + " " + descripcion);
        try (Connection con = conectar(); PreparedStatement ps = con.prepareStatement(
                "INSERT INTO auditoria (ip_origen, actor, accion, descripcion) VALUES (?, ?, ?, ?)")) {
            ps.setString(1, ip);
            ps.setString(2, id);
            ps.setString(3, accion);
            ps.setString(4, descripcion);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.out.println("[REGISTRY] No se pudo guardar en la auditoria: " + e.getMessage());
        }
    }

    // ---------- POST /alta ----------

    @PostMapping("/alta")
    public ResponseEntity<?> alta(@RequestBody Map<String, String> datos,
                                  HttpServletRequest request) {
        try {
            String id = datos.get("idEstacion");
            String ubicacion = datos.get("ubicacion");

            if (id == null || id.isBlank() || ubicacion == null || ubicacion.isBlank()) {
                return ResponseEntity.badRequest().body(Map.of("error", "Datos incompletos"));
            }

            String huella = obtenerHuella(request);
            // el certificado lleva los datos de la estación: solo puede darse de alta a sí misma
            if (!("CN=" + id).equals(nombreCertificado(request))) {
                log(request, "ALTA_FALLIDA", id, "El certificado presentado es de otra estacion");
                return ResponseEntity.status(HttpStatus.FORBIDDEN)
                        .body(Map.of("error", "El certificado no corresponde a " + id));
            }
            String credencial = generarCredencial();
            String hash = calcularHash(credencial);

            try (Connection con = conectar()) {

                // ¿existe ya la estación en la tabla de Central?
                boolean existe = false;
                int registrada = 0;
                String huellaGuardada = null;
                try (PreparedStatement ps = con.prepareStatement(
                        "SELECT registrada, huella_certificado FROM estaciones WHERE id = ?")) {
                    ps.setString(1, id);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            existe = true;
                            registrada = rs.getInt("registrada");
                            huellaGuardada = rs.getString("huella_certificado");
                        }
                    }
                }

                if (!existe) {
                    try (PreparedStatement ps = con.prepareStatement("""
                            INSERT INTO estaciones
                            (id, ubicacion, estado, huella_certificado, credencial_hash, registrada, fecha_registro)
                            VALUES (?, ?, 'DESCONECTADA', ?, ?, 1, datetime('now'))
                            """)) {
                        ps.setString(1, id);
                        ps.setString(2, ubicacion);
                        ps.setString(3, huella);
                        ps.setString(4, hash);
                        ps.executeUpdate();
                    }
                } else if (registrada == 0 && (huellaGuardada == null || huella.equals(huellaGuardada))) {
                    // estación precargada en BD o dada de baja antes: se (re)registra con este certificado
                    try (PreparedStatement ps = con.prepareStatement("""
                            UPDATE estaciones
                            SET ubicacion = ?, huella_certificado = ?, credencial_hash = ?,
                                registrada = 1, fecha_registro = datetime('now')
                            WHERE id = ?
                            """)) {
                        ps.setString(1, ubicacion);
                        ps.setString(2, huella);
                        ps.setString(3, hash);
                        ps.setString(4, id);
                        ps.executeUpdate();
                    }
                } else {
                    log(request, "ALTA_FALLIDA", id, "Alta rechazada: la estacion ya existe");
                    return ResponseEntity.status(HttpStatus.CONFLICT)
                            .body(Map.of("error", "La estacion ya existe"));
                }
            }

            log(request, "ALTA_OK", id, "Estacion " + id + " dada de alta en " + ubicacion);
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "estado", "OK",
                    "mensaje", "Estacion registrada",
                    "credencial", credencial));

        } catch (SecurityException e) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Certificado cliente no presentado"));
        } catch (SQLException e) {
            System.out.println("[REGISTRY] Error SQLite: " + e.getMessage());
            return ResponseEntity.internalServerError().body(Map.of("error", "Error en SQLite"));
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "No se pudo validar el certificado"));
        }
    }

    // ---------- DELETE /baja/{id} ----------

    @DeleteMapping("/baja/{id}")
    public ResponseEntity<?> baja(@PathVariable String id, HttpServletRequest request) {
        try {
            String huella = obtenerHuella(request);

            String sql = """
                UPDATE estaciones SET registrada = 0, credencial_hash = NULL, clave_cifrado = NULL
                WHERE id = ? AND huella_certificado = ? AND registrada = 1
                """;
            try (Connection con = conectar(); PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, id);
                ps.setString(2, huella);
                if (ps.executeUpdate() == 0) {
                    log(request, "BAJA_FALLIDA", id, "Baja denegada");
                    return ResponseEntity.status(HttpStatus.FORBIDDEN)
                            .body(Map.of("error", "Estacion no autorizada"));
                }
            }
            log(request, "BAJA_OK", id, "Estacion " + id + " dada de baja");
            return ResponseEntity.ok(Map.of("estado", "BAJA"));

        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Operacion denegada"));
        }
    }

    // ---------- PUT /renovar/{id}: nueva credencial (revoca la anterior) ----------

    @PutMapping("/renovar/{id}")
    public ResponseEntity<?> renovar(@PathVariable String id, HttpServletRequest request) {
        try {
            String huella = obtenerHuella(request);
            String credencial = generarCredencial();
            String hash = calcularHash(credencial);

            String sql = """
                UPDATE estaciones SET credencial_hash = ?, fecha_registro = datetime('now')
                WHERE id = ? AND huella_certificado = ? AND registrada = 1
                """;
            try (Connection con = conectar(); PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, hash);
                ps.setString(2, id);
                ps.setString(3, huella);
                if (ps.executeUpdate() == 0) {
                    return ResponseEntity.status(HttpStatus.FORBIDDEN)
                            .body(Map.of("error", "Estacion no autorizada"));
                }
            }
            log(request, "CREDENCIAL_RENOVADA", id, "Credencial renovada");
            return ResponseEntity.ok(Map.of("estado", "OK", "credencial", credencial));

        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Operacion denegada"));
        }
    }

    // ---------- GET /estacion/{id} ----------

    @GetMapping("/estacion/{id}")
    public ResponseEntity<?> consultar(@PathVariable String id, HttpServletRequest request) {
        try {
            String huella = obtenerHuella(request);

            String sql = """
                SELECT id, ubicacion, registrada FROM estaciones
                WHERE id = ? AND huella_certificado = ? AND registrada = 1
                """;
            try (Connection con = conectar(); PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, id);
                ps.setString(2, huella);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                                .body(Map.of("error", "Estacion no encontrada"));
                    }
                    return ResponseEntity.ok(Map.of(
                            "idEstacion", rs.getString("id"),
                            "ubicacion", rs.getString("ubicacion"),
                            "activa", rs.getInt("registrada") == 1));
                }
            }
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Certificado no valido"));
        }
    }

    // ---------- POST /autenticar (lo invoca WM_Central) ----------
    // Central presenta su propio certificado (mTLS), por eso aquí NO se compara la huella de la
    // estación: se valida id + credencial.

    @PostMapping("/autenticar")
    public ResponseEntity<?> autenticar(@RequestBody Map<String, String> datos, HttpServletRequest request) {
        try {
            String id = datos.get("idEstacion");
            String credencial = datos.get("credencial");
            if (id == null || credencial == null) {
                return ResponseEntity.badRequest().body(Map.of("estado", "DENEGADO"));
            }

            String sql = "SELECT credencial_hash FROM estaciones WHERE id = ? AND registrada = 1 AND credencial_hash IS NOT NULL";
            try (Connection con = conectar(); PreparedStatement ps = con.prepareStatement(sql)) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        log(request, "AUTENTICACION_FALLIDA", id, "Estacion no registrada");
                        return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                                .body(Map.of("estado", "DENEGADO"));
                    }
                    boolean valido = MessageDigest.isEqual(
                            rs.getString("credencial_hash").getBytes(StandardCharsets.UTF_8),
                            calcularHash(credencial).getBytes(StandardCharsets.UTF_8));
                    if (!valido) {
                        log(request, "AUTENTICACION_FALLIDA", id, "Credencial incorrecta");
                        return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                                .body(Map.of("estado", "DENEGADO"));
                    }
                }
            }
            log(request, "AUTENTICACION_OK", id, "Credencial valida");
            return ResponseEntity.ok(Map.of("estado", "AUTENTICADO"));

        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(Map.of("estado", "DENEGADO"));
        }
    }

    // ---------- GET /estaciones ----------

    @GetMapping("/estaciones")
    public ResponseEntity<?> listar(HttpServletRequest request) {
        try {
            obtenerHuella(request);
        } catch (Exception e) {
            log(request, "CONSULTA_FALLIDA", "EXTERNO", "Listado sin certificado cliente");
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of("error", "Certificado cliente no presentado"));
        }
        List<Map<String, Object>> resultado = new ArrayList<>();
        String sql = "SELECT id, ubicacion, registrada, fecha_registro FROM estaciones";

        try (Connection con = conectar();
             Statement st = con.createStatement();
             ResultSet rs = st.executeQuery(sql)) {

            while (rs.next()) {
                resultado.add(Map.of(
                        "idEstacion", rs.getString("id"),
                        "ubicacion", rs.getString("ubicacion"),
                        "activa", rs.getInt("registrada") == 1,
                        "fechaAlta", String.valueOf(rs.getString("fecha_registro"))));
            }
            return ResponseEntity.ok(resultado);

        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", "Error consultando SQLite"));
        }
    }

    public static void main(String[] args) {
        SpringApplication.run(WM_Registry.class, args);
        System.out.println("WM_Registry iniciado");
    }
}

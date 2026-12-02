import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.*;

import jakarta.servlet.http.HttpServletRequest;

import java.sql.*;
import java.security.*;
import java.security.cert.X509Certificate;

import java.util.Base64;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;

public class WM_Registry{
	
	private static final String DB = "jdbc:sqlite:wm_registry.db";
	
    private final SecureRandom random = new SecureRandom();

	
    private static Connection conectar() throws SQLException {

        return DriverManager.getConnection(DB);
    }



    private static void inicializarBD() {

        String sql = """
            CREATE TABLE IF NOT EXISTS ESTACIONES (
                id_estacion TEXT PRIMARY KEY,
                ubicacion TEXT NOT NULL,
                huella_certificado TEXT NOT NULL,
                credencial_hash TEXT NOT NULL,
                activa INTEGER DEFAULT 1,
                fecha_alta TEXT NOT NULL
            )
            """;

        try (Connection con = conectar();
             Statement st = con.createStatement()) {

            st.execute(sql);

            System.out.println("SQLite inicializada");

        } catch (Exception e) {

            System.err.println(e.getMessage());
        }
    }



    private String obtenerHuella(HttpServletRequest request)
            throws Exception {

        X509Certificate[] certificados =
            (X509Certificate[]) request.getAttribute(
                "jakarta.servlet.request.X509Certificate"
            );

        if (certificados == null ||
            certificados.length == 0) {

            throw new SecurityException(
                "Certificado cliente no presentado"
            );
        }

        byte[] hash = MessageDigest
            .getInstance("SHA-256")
            .digest(certificados[0].getEncoded());

        return Base64.getEncoder().encodeToString(hash);
    }



    private String generarCredencial() {

        byte[] bytes = new byte[32];

        random.nextBytes(bytes);

        return Base64.getUrlEncoder()
            .withoutPadding()
            .encodeToString(bytes);
    }


    private String calcularHash(String valor)
            throws Exception {

        byte[] hash = MessageDigest
            .getInstance("SHA-256")
            .digest(valor.getBytes(
                java.nio.charset.StandardCharsets.UTF_8
            ));

        return Base64.getEncoder().encodeToString(hash);
    }



    @PostMapping("/alta")
    public ResponseEntity<?> alta(
            @RequestBody Map<String, String> datos,
            HttpServletRequest request) {

        try {

            String id = datos.get("idEstacion");
            String ubicacion = datos.get("ubicacion");

            if (id == null || id.isBlank() ||
                ubicacion == null || ubicacion.isBlank()) {

                return ResponseEntity.badRequest().body(
                    Map.of("error", "Datos incompletos")
                );
            }

            String huella = obtenerHuella(request);

            String credencial = generarCredencial();

            String hash = calcularHash(credencial);

            String sql = """
                INSERT INTO ESTACIONES
                (id_estacion, ubicacion,
                 huella_certificado, credencial_hash,
                 activa, fecha_alta)
                VALUES (?, ?, ?, ?, 1, datetime('now'))
                """;

            try (Connection con = conectar();
                 PreparedStatement ps = con.prepareStatement(sql)) {

                ps.setString(1, id);
                ps.setString(2, ubicacion);
                ps.setString(3, huella);
                ps.setString(4, hash);

                ps.executeUpdate();
            }

            return ResponseEntity.status(HttpStatus.CREATED).body(
                Map.of(
                    "estado", "OK",
                    "mensaje", "Estacion registrada",
                    "credencial", credencial
                )
            );

        } catch (SQLException e) {

            if (e.getMessage() != null &&
                e.getMessage().contains("UNIQUE")) {

                return ResponseEntity.status(
                    HttpStatus.CONFLICT
                ).body(Map.of(
                    "error", "La estacion ya existe"
                ));
            }

            return ResponseEntity.internalServerError().body(
                Map.of("error", "Error en SQLite")
            );

        } catch (Exception e) {

            return ResponseEntity.status(
                HttpStatus.FORBIDDEN
            ).body(Map.of(
                "error", "No se pudo validar el certificado"
            ));
        }
    }

    

    @DeleteMapping("/baja/{id}")
    public ResponseEntity<?> baja(
            @PathVariable String id,
            HttpServletRequest request) {

        try {

            String huella = obtenerHuella(request);

            String sql = """
                UPDATE ESTACIONES
                SET activa = 0
                WHERE id_estacion = ?
                AND huella_certificado = ?
                AND activa = 1
                """;

            try (Connection con = conectar();
                 PreparedStatement ps = con.prepareStatement(sql)) {

                ps.setString(1, id);
                ps.setString(2, huella);

                if (ps.executeUpdate() == 0) {
                    return ResponseEntity.status(
                        HttpStatus.FORBIDDEN
                    ).body(Map.of(
                        "error", "Estacion no autorizada"
                    ));
                }
            }

            return ResponseEntity.ok(
                Map.of("estado", "BAJA")
            );

        } catch (Exception e) {

            return ResponseEntity.status(
                HttpStatus.FORBIDDEN
            ).body(Map.of("error", "Operacion denegada"));
        }
    }



    @GetMapping("/estacion/{id}")
    public ResponseEntity<?> consultar(
            @PathVariable String id,
            HttpServletRequest request) {

        try {

            String huella = obtenerHuella(request);

            String sql = """
                SELECT id_estacion, ubicacion, activa
                FROM ESTACIONES
                WHERE id_estacion = ?
                AND huella_certificado = ?
                AND activa = 1
                """;

            try (Connection con = conectar();
                 PreparedStatement ps = con.prepareStatement(sql)) {

                ps.setString(1, id);
                ps.setString(2, huella);

                try (ResultSet rs = ps.executeQuery()) {

                    if (!rs.next()) {
                        return ResponseEntity.status(
                            HttpStatus.NOT_FOUND
                        ).body(Map.of(
                            "error", "Estacion no encontrada"
                        ));
                    }

                    return ResponseEntity.ok(
                        Map.of(
                            "idEstacion",
                            rs.getString("id_estacion"),

                            "ubicacion",
                            rs.getString("ubicacion"),

                            "activa",
                            rs.getInt("activa") == 1
                        )
                    );
                }
            }

        } catch (Exception e) {

            return ResponseEntity.status(
                HttpStatus.FORBIDDEN
            ).body(Map.of("error", "Certificado no valido"));
        }
    }



    @PostMapping("/autenticar")
    public ResponseEntity<?> autenticar(
            @RequestBody Map<String, String> datos,
            HttpServletRequest request) {

        try {

            String id = datos.get("idEstacion");
            String credencial = datos.get("credencial");

            if (id == null || credencial == null) {
                return ResponseEntity.badRequest().body(
                    Map.of("estado", "DENEGADO")
                );
            }

            String huella = obtenerHuella(request);

            String sql = """
                SELECT credencial_hash
                FROM ESTACIONES
                WHERE id_estacion = ?
                AND huella_certificado = ?
                AND activa = 1
                """;

            try (Connection con = conectar();
                 PreparedStatement ps = con.prepareStatement(sql)) {

                ps.setString(1, id);
                ps.setString(2, huella);

                try (ResultSet rs = ps.executeQuery()) {

                    if (!rs.next()) {
                        return ResponseEntity.status(
                            HttpStatus.UNAUTHORIZED
                        ).body(Map.of(
                            "estado", "DENEGADO"
                        ));
                    }

                    String hashGuardado =
                        rs.getString("credencial_hash");

                    String hashRecibido =
                        calcularHash(credencial);

                    boolean valido = MessageDigest.isEqual(
                        hashGuardado.getBytes(
                            java.nio.charset.StandardCharsets.UTF_8
                        ),
                        hashRecibido.getBytes(
                            java.nio.charset.StandardCharsets.UTF_8
                        )
                    );

                    if (!valido) {
                        return ResponseEntity.status(
                            HttpStatus.UNAUTHORIZED
                        ).body(Map.of(
                            "estado", "DENEGADO"
                        ));
                    }
                }
            }

            return ResponseEntity.ok(
                Map.of("estado", "AUTENTICADO")
            );

        } catch (Exception e) {

            return ResponseEntity.status(
                HttpStatus.UNAUTHORIZED
            ).body(Map.of("estado", "DENEGADO"));
        }
    }



    @GetMapping("/estaciones")
    public ResponseEntity<?> listar() {

        List<Map<String, Object>> resultado =
            new ArrayList<>();

        String sql = """
            SELECT id_estacion, ubicacion,
                   activa, fecha_alta
            FROM ESTACIONES
            """;

        try (Connection con = conectar();
             Statement st = con.createStatement();
             ResultSet rs = st.executeQuery(sql)) {

            while (rs.next()) {

                resultado.add(Map.of(
                    "idEstacion",
                    rs.getString("id_estacion"),

                    "ubicacion",
                    rs.getString("ubicacion"),

                    "activa",
                    rs.getInt("activa") == 1,

                    "fechaAlta",
                    rs.getString("fecha_alta")
                ));
            }

            return ResponseEntity.ok(resultado);

        } catch (Exception e) {

            return ResponseEntity.internalServerError().body(
                Map.of("error", "Error consultando SQLite")
            );
        }
    }
    
    
	public static void main(String [] args) {
		inicializarBD();

        SpringApplication.run(WM_Registry.class, args);

        System.out.println("WM_Registry iniciado");
	}
}
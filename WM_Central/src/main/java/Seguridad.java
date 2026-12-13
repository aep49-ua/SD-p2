import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

// seguridad de Central con las estaciones: autenticación con la credencial del Registry y cifrado simétrico AES-GCM
// la clave de cada estación se genera al azar al autenticarse y se guarda solo en la BD; no hay ninguna clave en el código
public class Seguridad {

    private static final SecureRandom random = new SecureRandom();
    // las credenciales caducan; por defecto a las 24 horas de darse de alta o renovarse
    private static final long HORAS_CREDENCIAL = Long.parseLong(System.getenv().getOrDefault("TOKEN_TTL_HORAS", "24"));

    // hash de la credencial, igual que lo calcula WM_Registry (SHA-256 en Base64)
    private static String calcularHash(String valor) throws Exception {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(valor.getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(hash);
    }

    // comprueba la credencial que manda el monitor; devuelve OK o el motivo por el que se deniega
    public static String autenticar(String idEstacion, String credencial) {
        String sql = "SELECT registrada, credencial_hash, fecha_registro FROM estaciones WHERE id = ?";
        try (Connection con = DatabaseInitializer.conectar(); PreparedStatement ps = con.prepareStatement(sql)) {
            ps.setString(1, idEstacion);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next() || rs.getInt("registrada") != 1 || rs.getString("credencial_hash") == null) {
                    return "Estacion no registrada en WM_Registry";
                }
                boolean valida = MessageDigest.isEqual(rs.getString("credencial_hash").getBytes(StandardCharsets.UTF_8),
                        calcularHash(credencial).getBytes(StandardCharsets.UTF_8));
                if (!valida) {
                    return "Credencial incorrecta";
                }
                // fecha_registro la escribe SQLite en UTC: yyyy-MM-dd HH:mm:ss
                String fecha = rs.getString("fecha_registro");
                if (fecha != null) {
                    LocalDateTime alta = LocalDateTime.parse(fecha.replace(' ', 'T'));
                    if (Duration.between(alta, LocalDateTime.now(ZoneOffset.UTC)).toHours() >= HORAS_CREDENCIAL) {
                        return "Credencial caducada: renuevela desde el menu de WM_WS_M";
                    }
                }
                return "OK";
            }
        } catch (Exception e) {
            return "Error al validar la credencial: " + e.getMessage();
        }
    }

    // genera una clave AES-256 nueva para la estación y la guarda; se llama al autenticarse si no tiene ninguna (la primera vez o tras revocarla)
    public static String nuevaClave(String idEstacion) throws Exception {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String clave = Base64.getEncoder().encodeToString(bytes);
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement ps = con.prepareStatement("UPDATE estaciones SET clave_cifrado = ? WHERE id = ?")) {
            ps.setString(1, clave);
            ps.setString(2, idEstacion);
            ps.executeUpdate();
        }
        return clave;
    }

    // clave actual de la estación, o null si no tiene (no se ha autenticado o se ha revocado)
    // se lee siempre de la BD para que un cambio de clave o una baja en WM_Registry se noten al momento
    public static String claveDe(String idEstacion) {
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement ps = con.prepareStatement("SELECT clave_cifrado FROM estaciones WHERE id = ?")) {
            ps.setString(1, idEstacion);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getString(1) != null) {
                    return rs.getString(1);
                }
            }
        } catch (Exception e) {
            System.err.println("[Seguridad] No se pudo leer la clave de " + idEstacion + ": " + e.getMessage());
        }
        return null;
    }

    // borra la clave de la estación; no podrá comunicarse hasta que se autentique otra vez
    public static void revocar(String idEstacion) throws Exception {
        try (Connection con = DatabaseInitializer.conectar();
             PreparedStatement ps = con.prepareStatement("UPDATE estaciones SET clave_cifrado = NULL WHERE id = ?")) {
            ps.setString(1, idEstacion);
            ps.executeUpdate();
        }
    }

    // AES-256 en modo GCM: cifra y además detecta cualquier cambio en el mensaje o una clave distinta
    // resultado: Base64( iv de 12 bytes + texto cifrado con su etiqueta de autenticación )
    public static String cifrar(String claveBase64, String texto) throws Exception {
        byte[] iv = new byte[12];
        random.nextBytes(iv);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES"), new GCMParameterSpec(128, iv));
        byte[] cifrado = cipher.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        byte[] salida = new byte[iv.length + cifrado.length];
        System.arraycopy(iv, 0, salida, 0, iv.length);
        System.arraycopy(cifrado, 0, salida, iv.length, cifrado.length);
        return Base64.getEncoder().encodeToString(salida);
    }

    // devuelve el texto en claro, o null si la clave no es la correcta o el mensaje está alterado
    public static String descifrar(String claveBase64, String datos) {
        try {
            byte[] todo = Base64.getDecoder().decode(datos);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES"),
                    new GCMParameterSpec(128, todo, 0, 12));
            return new String(cipher.doFinal(todo, 12, todo.length - 12), StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }

    // mensaje para Kafka: ENC#<estación>#<datos cifrados>; la estación va en claro para saber qué clave usar
    // devuelve null si la estación no tiene clave (revocada o sin autenticar)
    public static String cifrarMensaje(String idEstacion, String texto) {
        String clave = claveDe(idEstacion);
        if (clave == null) {
            return null;
        }
        try {
            return "ENC#" + idEstacion + "#" + cifrar(clave, texto);
        } catch (Exception e) {
            return null;
        }
    }
}

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

// cifrado simétrico de los mensajes entre la estación y Central: AES-256 en modo GCM
// la clave la entrega Central al autenticarse el monitor (es distinta para cada estación) y no está en el código
public class Cifrado {

    private static final SecureRandom random = new SecureRandom();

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

    // para simular un cambio de clave en un solo extremo: la misma clave con un byte distinto
    public static String alterar(String claveBase64) {
        byte[] bytes = Base64.getDecoder().decode(claveBase64);
        bytes[0] ^= 0x55;
        return Base64.getEncoder().encodeToString(bytes);
    }
}

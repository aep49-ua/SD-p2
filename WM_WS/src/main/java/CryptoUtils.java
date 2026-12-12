import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;


// Para WM_WS_M, WM_WS_E y WM_Central.
public final class CryptoUtils {

    private static final SecureRandom RND = new SecureRandom();
    private static final int IV_LEN = 12;
    private static final int TAG_BITS = 128;

    private CryptoUtils() { }

    /** SHA-256 de un texto (bytes). La Central lo tiene como hex en estaciones.credencial_hash. */
    public static byte[] sha256(String s) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) sb.append(String.format("%02x", x));
        return sb.toString();
    }

    public static byte[] fromHex(String h) {
        byte[] out = new byte[h.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(h.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    /** Clave simétrica nueva de 256 bits en Base64 (la genera la Central en cada autenticación / restauración). */
    public static String generarClaveB64() {
        byte[] k = new byte[32];
        RND.nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }

    /** Nonce aleatorio para la autenticación. */
    public static String nonce() {
        byte[] n = new byte[16];
        RND.nextBytes(n);
        return Base64.getEncoder().encodeToString(n);
    }

    /** HMAC-SHA256 en Base64. */
    public static String hmacB64(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return Base64.getEncoder().encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Cifra con AES-256-GCM. aad = id de la estación. */
    public static String cifrar(byte[] key, String claro, String aad) {
        try {
            byte[] iv = new byte[IV_LEN];
            RND.nextBytes(iv);
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, iv));
            c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            byte[] ct = c.doFinal(claro.getBytes(StandardCharsets.UTF_8));
            byte[] out = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, out, 0, iv.length);
            System.arraycopy(ct, 0, out, iv.length, ct.length);
            return Base64.getEncoder().encodeToString(out);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Descifra; devuelve null si la clave es incorrecta o el mensaje fue alterado. */
    public static String descifrar(byte[] key, String b64, String aad) {
        try {
            byte[] in = Base64.getDecoder().decode(b64);
            if (in.length <= IV_LEN) return null;
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, in, 0, IV_LEN));
            c.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            return new String(c.doFinal(in, IV_LEN, in.length - IV_LEN), StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }
}

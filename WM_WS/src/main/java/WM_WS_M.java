import java.io.*;
import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.*;
import java.security.KeyStore;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;


public class WM_WS_M {

    // conexión del monitor con Central
    private Socket skMonitorCentral = null;
    private String ipCentral;
    private String puertoCentral;
    private String idEstacion;
    private String ubicacion;

    // para avisar de la avería a Central una sola vez hasta que se resuelva
    private boolean averiaReportada = false;

    // ---- Seguridad con Central ----
    // clave de cifrado que entrega Central al autenticarse; es solo de esta estación y no se guarda en disco
    private volatile String clave = null;
    // si Central deniega la autenticación o revoca las claves, el monitor no reintenta solo: hay que usar la opción 6 del menú
    private volatile boolean autenticacionPendiente = false;

    // true mientras la conexión con Central está registrada y funcionando
    private boolean conectado = false;
    // último aviso de conexión mostrado, para no repetirlo en cada reintento y tapar el menú
    private String ultimoAviso = "";

    // ---- WM_Registry (API REST sobre HTTPS con autenticación mutua) ----
    private static final String PASSWORD_CERT = System.getenv().getOrDefault("CERT_PASSWORD", "passwordCertificados");
    private String registryUrl = "https://localhost:8443";   // 6º argumento opcional
    private volatile String credencial = null;               // la usará WM_Central en la autenticación
    private HttpClient httpClient = null;

    /*
     * Lee datos del socket utilizando DataInputStream.
     */
    public String leeSocket(Socket p_sk, String p_Datos) {
        try {
            InputStream aux = p_sk.getInputStream();
            DataInputStream flujo = new DataInputStream(aux);
            p_Datos = flujo.readUTF();
            // con Central todo va cifrado una vez autenticados; el socket del engine va en claro (es de la misma máquina)
            if (clave != null && p_sk == skMonitorCentral) {
                String claro = Cifrado.descifrar(clave, p_Datos);
                if (claro == null) {
                    // Central avisa en claro de que la clave está revocada o no coincide
                    System.out.println("\n==================== [" + idEstacion + "] INCIDENCIA CON WM_CENTRAL ====================");
                    System.out.println("Imposible comunicar con WM_Central. Mensajes no comprensibles: la clave de cifrado es incorrecta o ha sido revocada.");
                    System.out.println("Use la opción 6 del menú para autenticarse de nuevo y obtener nuevas claves.");
                    clave = null;
                    autenticacionPendiente = true;
                    return "";
                }
                p_Datos = claro;
            }
        } catch (Exception e) {
            System.out.println("Error al leer del socket: " + e.getMessage());
        }
        return p_Datos;
    }

    /*
     * Escribe datos en el socket utilizando DataOutputStream.
     */
    public void escribeSocket(Socket p_sk, String p_Datos) {
        try {
            OutputStream aux = p_sk.getOutputStream();
            DataOutputStream flujo = new DataOutputStream(aux);
            if (clave != null && p_sk == skMonitorCentral) {
                p_Datos = Cifrado.cifrar(clave, p_Datos);
            }
            flujo.writeUTF(p_Datos);
        } catch (Exception e) {
            System.out.println("Error al escribir en el socket: " + e.getMessage());
        }
    }

    // manda una trama a Central y devuelve su respuesta; reintenta hasta 3 veces si hay NACK o llega corrupta, y devuelve null si se pierde la conexión
    private String enviarACentral(String datos) {
        for (int intento = 0; intento < 3; intento++) {
            escribeSocket(skMonitorCentral, ProtocoloUtils.empaquetarTrama(datos));

            String ack = leeSocket(skMonitorCentral, "");
            if (ack == null || ack.isEmpty()) {
                return null;
            }
            // Central no entendió la trama (LRC mal), se vuelve a enviar
            if (ack.equals(ProtocoloUtils.NACK)) {
                continue;
            }

            String respuesta = leeSocket(skMonitorCentral, "");
            String datosRecibir = ProtocoloUtils.desempaquetarYValidar(respuesta);
            if (datosRecibir == null) {
                System.err.println("Trama corrupta o LRC inválido recibido de WM_Central.");
                escribeSocket(skMonitorCentral, ProtocoloUtils.NACK);
                continue;
            }
            // la respuesta llegó bien, se confirma con ACK
            escribeSocket(skMonitorCentral, ProtocoloUtils.ACK);
            return datosRecibir;
        }
        return null;
    }

    // AUTH#<id>#<credencial>: va dentro del canal TLS y todavía sin cifrar; la respuesta trae la clave simétrica de esta estación
    // devuelve 1 si Central autentica, 0 si no contesta y 0 también si deniega (queda pendiente de la opción 6 del menú)
    private int autenticarEnCentral() {
        escribeSocket(skMonitorCentral, ProtocoloUtils.empaquetarTrama("AUTH#" + idEstacion + "#" + credencial));

        String ack = leeSocket(skMonitorCentral, "");
        if (ack == null || ack.isEmpty()) {
            return 0;
        }
        String respuesta = leeSocket(skMonitorCentral, "");
        String datos = ProtocoloUtils.desempaquetarYValidar(respuesta);
        if (datos == null) {
            System.out.println("Respuesta de autenticación no válida de WM_Central.");
            return 0;
        }
        if (!datos.startsWith("STATUS#OK#")) {
            System.out.println("\n==================== [" + idEstacion + "] AUTENTICACIÓN DENEGADA POR WM_CENTRAL ====================");
            System.out.println("Motivo: " + datos.substring(datos.lastIndexOf('#') + 1));
            System.out.println("Regístrese o renueve la credencial en WM_Registry y use la opción 6 del menú.");
            autenticacionPendiente = true;
            return 0;
        }
        // a partir de aquí todo con Central va cifrado, incluida la confirmación de esta misma respuesta
        clave = datos.substring("STATUS#OK#".length());
        escribeSocket(skMonitorCentral, ProtocoloUtils.ACK);
        System.out.println("Autenticado en WM_Central. Clave de cifrado recibida.");
        return 1;
    }

    private void avisar(String texto) {
        if (!texto.equals(ultimoAviso)) {
            ultimoAviso = texto;
            System.out.println(texto);
        }
    }

    // abre la conexión con Central y registra la estación; devuelve 1 si Central acepta, -1 si rechaza y 0 si no se pudo conectar
    private int conectarYRegistrar() {
        try {
            if (skMonitorCentral != null && !skMonitorCentral.isClosed()) {
                skMonitorCentral.close();
            }

            clave = null;
            // sin credencial del Registry o con la autenticación denegada no se intenta conectar
            if (credencial == null) {
                avisar("Sin credencial: regístrese en WM_Registry (opción 1 del menú) para poder autenticarse en WM_Central.");
                return 0;
            }
            if (autenticacionPendiente) {
                avisar("Pendiente de autenticación: use la opción 6 del menú para autenticarse en WM_Central.");
                return 0;
            }

            // 1. Abrir la conexión segura (TLS) con el servidor WM_Central; solo se confía en su certificado (monitor-truststore.p12)
            int p_wm_central = Integer.parseInt(puertoCentral);
            Socket plano = new Socket();
            // 5 s de espera para conectar y para leer, para que no se quede colgado si Central no está
            plano.connect(new InetSocketAddress(ipCentral, p_wm_central), 5000);
            SSLSocket seguro = (SSLSocket) crearSSLContext().getSocketFactory().createSocket(plano, ipCentral, p_wm_central, true);
            seguro.setSoTimeout(5000);
            seguro.startHandshake();
            skMonitorCentral = seguro;
            System.out.println("Conectado de forma segura con el servidor WM_Central en " + ipCentral + ":" + p_wm_central);

            // 1b. Autenticación con la credencial del Registry; si es correcta Central devuelve la clave de cifrado de esta estación
            int auth = autenticarEnCentral();
            if (auth != 1) {
                return auth;
            }

            // 2. Construir la trama con formato: REGISTRO#<ID_ESTACION>#<UBICACION>
            String tramaEnvio = "REGISTRO#" + idEstacion + "#" + ubicacion;
            System.out.println("Enviando trama: " + tramaEnvio);

            String datosRecibir = enviarACentral(tramaEnvio);
            if (datosRecibir == null) {
                System.out.println("Sin respuesta válida de WM_Central.");
                return 0;
            }

            System.out.println("Respuesta del servidor: " + datosRecibir);
            if (datosRecibir.startsWith("STATUS#OK")) {
                System.out.println("\n==================== [" + idEstacion + "] REGISTRADA EN WM_CENTRAL ====================");
            }
            return datosRecibir.startsWith("STATUS#OK") ? 1 : -1;

        } catch (Exception e) {
            avisar("Imposible conectar con WM_Central: " + e.getMessage() + ". Reintentando...");
            clave = null;
            return 0;
        }
    }

    // un intento de registrarse; si no sale se vuelve a probar en el siguiente latido, sin dejar de atender al engine
    private void reconectar() throws InterruptedException {
        int resultado = conectarYRegistrar();
        if (resultado == -1) {
            System.out.println("WM_Central rechaza el registro de " + idEstacion + ". Fin.");
            System.exit(-1);
        }
        conectado = resultado == 1;
        if (conectado) {
            ultimoAviso = "";
            // si había una avería sin resolver se vuelve a avisar después de reconectar
            if (averiaReportada) {
                enviarACentral("AVERIA#" + idEstacion);
            }
        }
    }

    // envía un mensaje a Central; si no hay conexión, o falla, reconecta y lo vuelve a enviar
    private void reportarCentral(String datos) throws InterruptedException {
        if (conectado) {
            if (enviarACentral(datos) != null) {
                return;
            }
            conectado = false;
            System.out.println("Imposible conectar con WM_Central: conexión perdida. Reconectando...");
        }
        reconectar();
        if (conectado) {
            enviarACentral(datos);
        }
    }

    // ping a Central para que sepa que la estación sigue viva
    private void latido() throws InterruptedException {
        reportarCentral("PING#" + idEstacion);
    }

    // registra la estación en Central y después atiende al engine: le pregunta su estado cada segundo y avisa a Central de las averías y de su resolución
    public void registrarEstacion(String ip_wm_central, String puerto_wm_central, String idEstacion, String ubicacion, String puerto_WM_WS_E) {
        this.ipCentral = ip_wm_central;
        this.puertoCentral = puerto_wm_central;
        this.idEstacion = idEstacion;
        this.ubicacion = ubicacion;

        ServerSocket skMonitorEngine = null;

        try {
            reconectar();
            // Una vez recibida la confirmación de WM_Central esperaremos a que nos acepte la conexion por parte de WM_WS_E

            // Creamos una conexion con WM_WS_E
            skMonitorEngine = new ServerSocket(Integer.parseInt(puerto_WM_WS_E));
            // cada 3 s sin que el engine se conecte se manda un ping a Central (o se reintenta la conexión)
            skMonitorEngine.setSoTimeout(3000);
            System.out.println("Escucho el puerto " + puerto_WM_WS_E);


            for(;;)
            {
                Socket engineCliente = null;
                try {
                    // Esperamos a que acepte la conexion WM_WS_E
                    try {
                        engineCliente = skMonitorEngine.accept();
                    } catch (SocketTimeoutException e) {
                        latido();
                        continue;
                    }
                    System.out.println("WM_WS_E conectado");
                    // si el engine no contesta en 3 s se considera caído
                    engineCliente.setSoTimeout(3000);

                    int ciclos = 0;
                    for(;;)
                    {
                        // Le mandamos un mensaje de comprobación de estado de salud
                        // al engine se le pasa la clave de cifrado que dio Central para que cifre sus mensajes de Kafka
                        String claveActual = clave;
                        String datosEnviarE = ProtocoloUtils.empaquetarTrama("ESTADO#" + idEstacion + "#" + (claveActual == null ? "-" : claveActual));
                        escribeSocket(engineCliente, datosEnviarE);

                        // Si no hemos recibido ningún mensaje de WM_WS_E o el mensaje de respuesta es tipo KO
                        // enviamos un mensaje de avería al WM_Central
                        String msg_WM_WS_E = leeSocket(engineCliente, "");
                        String recibeDatos = ProtocoloUtils.desempaquetarYValidar(msg_WM_WS_E);

                        // sin respuesta o con KO del engine hay avería
                        if (recibeDatos == null || recibeDatos.isEmpty() || "KO".equals(recibeDatos))
                        {
                            if (!averiaReportada)
                            {
                                System.out.println("\n==================== [" + idEstacion + "] AVERÍA DETECTADA: se notifica a WM_Central ====================");
                                averiaReportada = true;
                                reportarCentral("AVERIA#" + idEstacion);
                            }
                            // si el engine ha desaparecido se sale de este bucle y se vuelve a esperar a que se conecte
                            if (recibeDatos == null || recibeDatos.isEmpty())
                            {
                                break;
                            }
                        }
                        // el engine vuelve a contestar OK después de una avería: se avisa de que está resuelta
                        else if (recibeDatos.equals("OK") && averiaReportada)
                        {
                            System.out.println("\n==================== [" + idEstacion + "] AVERÍA RESUELTA: se notifica a WM_Central ====================");
                            averiaReportada = false;
                            reportarCentral("RESUELTA#" + idEstacion);
                        }

                        // cada 3 ciclos (unos 3 s) un ping a Central, o un reintento si no hay conexión
                        if (++ciclos % 3 == 0) {
                            latido();
                            // si acaba de autenticarse, el engine tiene que recibir ya la clave nueva
                            if (clave != null && !clave.equals(claveActual)) {
                                continue;
                            }
                        }
                        Thread.sleep(1000);
                    }

                } catch (Exception e) {
                    System.out.println("Error en la comunicación: " + e.getMessage());
                } finally {
                    try {
                        if (engineCliente != null && !engineCliente.isClosed()) {
                            engineCliente.close();
                            System.out.println("Conexión cerrada limpiamente.");
                        }
                    } catch (IOException e) {
                        System.out.println("Error al cerrar el socket: " + e.getMessage());
                    }
                }
            }

        } catch (Exception e) {
            System.out.println("Error en la comunicación: " + e.getMessage());
        } finally {
            try {
                if (skMonitorEngine != null && !skMonitorEngine.isClosed()) {
                    skMonitorEngine.close();
                    System.out.println("Conexión cerrada limpiamente.");
                }
                if (skMonitorCentral != null && !skMonitorCentral.isClosed()) {
                    skMonitorCentral.close();
                }
            } catch (IOException e) {
                System.out.println("Error al cerrar el socket: " + e.getMessage());
            }
        }
    }


    // =====================================================================
    //                  COMUNICACIÓN CON WM_REGISTRY (REST + mTLS)
    // =====================================================================

    // Contexto TLS: certificado propio de la estación (monitor-<ID>.p12) y CA/certificado del Registry en el que se confía
    private SSLContext crearSSLContext() throws Exception {
        char[] password = PASSWORD_CERT.toCharArray();

        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (FileInputStream fis = new FileInputStream("monitor-" + idEstacion + ".p12")) {
            keyStore.load(fis, password);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, password);

        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        try (FileInputStream fis = new FileInputStream("monitor-truststore.p12")) {
            trustStore.load(fis, password);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);

        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return sslContext;
    }

    // el cliente HTTPS se crea una sola vez
    private synchronized HttpClient cliente() throws Exception {
        if (httpClient == null) {
            httpClient = HttpClient.newBuilder()
                    .sslContext(crearSSLContext())
                    .connectTimeout(java.time.Duration.ofSeconds(5))
                    .build();
        }
        return httpClient;
    }

    private static String escapaJson(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    // extrae "credencial":"..." de la respuesta JSON (sin librerías externas)
    private static String extraerCredencial(String json) {
        Matcher m = Pattern.compile("\"credencial\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    private void guardarCredencial(String cred) {
        this.credencial = cred;
        try {
            Files.writeString(Path.of("credencial-" + idEstacion + ".txt"), cred);
        } catch (IOException e) {
            System.err.println("No se pudo guardar la credencial en disco: " + e.getMessage());
        }
    }

    private void cargarCredencial() {
        try {
            Path p = Path.of("credencial-" + idEstacion + ".txt");
            if (Files.exists(p)) {
                credencial = Files.readString(p).trim();
                System.out.println("Credencial cargada desde disco.");
            }
        } catch (IOException e) {
            System.err.println("No se pudo leer la credencial: " + e.getMessage());
        }
    }

    // llamada genérica al Registry; devuelve la respuesta o null si falla la conexión
    private HttpResponse<String> llamarRegistry(String metodo, String ruta, String json) {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder()
                    .uri(URI.create(registryUrl + ruta))
                    .timeout(java.time.Duration.ofSeconds(10));
            switch (metodo) {
                case "POST" -> b.header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(json));
                case "PUT" -> b.PUT(HttpRequest.BodyPublishers.noBody());
                case "DELETE" -> b.DELETE();
                default -> b.GET();
            }
            return cliente().send(b.build(), HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            System.err.println("WM_Registry no responde (" + registryUrl + "). Inténtelo de nuevo más tarde.");
            return null;
        }
    }

    // ALTA: POST /api/registry/alta
    private boolean registrarEnWMRegistry() {
        String json = String.format("{\"idEstacion\":\"%s\",\"ubicacion\":\"%s\"}",
                escapaJson(idEstacion), escapaJson(ubicacion));
        HttpResponse<String> r = llamarRegistry("POST", "/api/registry/alta", json);
        if (r == null) return false;

        if (r.statusCode() != 200 && r.statusCode() != 201) {
            System.err.println("Registro rechazado (" + r.statusCode() + "): " + r.body());
            return false;
        }
        String cred = extraerCredencial(r.body());
        if (cred == null) {
            System.err.println("Respuesta de WM_Registry sin credencial: " + r.body());
            return false;
        }
        guardarCredencial(cred);
        System.out.println("Estación " + idEstacion + " registrada en WM_Registry. Credencial recibida y guardada.");
        return true;
    }

    // RENOVAR: PUT /api/registry/renovar/{id}  (revoca la anterior y entrega una nueva)
    private boolean renovarCredencial() {
        HttpResponse<String> r = llamarRegistry("PUT", "/api/registry/renovar/" + idEstacion, null);
        if (r == null) return false;
        if (r.statusCode() != 200) {
            System.err.println("Renovación rechazada (" + r.statusCode() + "): " + r.body());
            return false;
        }
        String cred = extraerCredencial(r.body());
        if (cred == null) return false;
        guardarCredencial(cred);
        System.out.println("Credencial renovada y guardada.");
        return true;
    }

    // BAJA: DELETE /api/registry/baja/{id}
    private boolean darDeBajaEnWMRegistry() {
        HttpResponse<String> r = llamarRegistry("DELETE", "/api/registry/baja/" + idEstacion, null);
        if (r == null) return false;
        if (r.statusCode() != 200) {
            System.err.println("Baja rechazada (" + r.statusCode() + "): " + r.body());
            return false;
        }
        credencial = null;
        try { Files.deleteIfExists(Path.of("credencial-" + idEstacion + ".txt")); } catch (IOException ignored) { }
        System.out.println("Estación " + idEstacion + " dada de baja en WM_Registry.");
        return true;
    }

    // CONSULTA: GET /api/registry/estacion/{id}
    private void consultarEnWMRegistry() {
        HttpResponse<String> r = llamarRegistry("GET", "/api/registry/estacion/" + idEstacion, null);
        if (r != null) {
            System.out.println("WM_Registry (" + r.statusCode() + "): " + r.body());
        }
    }

    // menú interactivo (hilo aparte para no bloquear el bucle de monitorización)
    private void menu() {
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        for (;;) {
            System.out.println("\n--- MENÚ MONITOR [" + idEstacion + "] ---");
            System.out.println("1. Registrarse en WM_Registry (alta)");
            System.out.println("2. Renovar credencial");
            System.out.println("3. Darse de baja en WM_Registry");
            System.out.println("4. Consultar estado en WM_Registry");
            System.out.println("5. Ver credencial actual");
            System.out.println("6. Autenticarse en WM_Central (obtener claves de cifrado)");
            System.out.print("Opción: ");
            try {
                String op = in.readLine();
                if (op == null) return;   // stdin cerrado (p. ej. Docker sin -it)
                switch (op.trim()) {
                    case "1" -> registrarEnWMRegistry();
                    case "2" -> renovarCredencial();
                    case "3" -> darDeBajaEnWMRegistry();
                    case "4" -> consultarEnWMRegistry();
                    case "5" -> System.out.println(credencial == null ? "Sin credencial." : "Credencial: " + credencial);
                    case "6" -> {
                        // se vuelve a intentar la autenticación; el bucle de conexión la hace en unos segundos
                        autenticacionPendiente = false;
                        System.out.println("Autenticando en WM_Central...");
                    }
                    default -> System.out.println("Opción no válida.");
                }
            } catch (IOException e) {
                return;
            }
        }
    }


    // monitor de la estación: se registra en Central y hace de intermediario con el engine
    public static void main(String[] args) {
        WM_WS_M monitor = new WM_WS_M();
        BufferedReader br = new BufferedReader(new InputStreamReader(System.in));

        // hacen falta el puerto del engine, la ip y el puerto de Central y el id de la estación; la ubicación y la URL del Registry son opcionales
        if (args.length < 4) {
            System.out.println("Uso: java WM_WS_M <puerto_WM_WS_E> <ip_WM_Central> <puerto_WM_Central> <id_ws> [ubicacion] [url_registry]");
            System.exit(-1);
        }

        String idEstacion = "";
        String ubicacion = "";

        String puerto_WM_WS_E = args[0];
        String ip_wm_central = args[1];
        String puerto_wm_central = args[2];
        String id_ws = args[3];

        try {
            idEstacion = id_ws;

            // si la ubicación no viene por argumento se pregunta por teclado
            if (args.length >= 5) {
                ubicacion = args[4];
            } else {
                System.out.print("Introduzca la ubicación (ej. River Park): ");
                ubicacion = br.readLine();
            }
            if (ubicacion == null || ubicacion.trim().isEmpty()) {
                System.out.println("Falta la ubicación de la estación.");
                System.exit(-1);
            }
            if (args.length >= 6) {
                monitor.registryUrl = args[5];
            }

            // datos necesarios para el menú del Registry
            monitor.idEstacion = idEstacion;
            monitor.ubicacion = ubicacion;
            monitor.cargarCredencial();

            Thread hiloMenu = new Thread(monitor::menu, "menu-registry");
            hiloMenu.setDaemon(true);
            hiloMenu.start();

            monitor.registrarEstacion(ip_wm_central, puerto_wm_central, idEstacion, ubicacion, puerto_WM_WS_E);

        } catch (Exception e) {
            System.out.println("Error en la lectura de entrada: " + e.getMessage());
        }
    }
}

public class WM_API {

	// topic por el que la API avisa a Central de las alertas climáticas
	public static final String TOPIC_ALERTAS = "wm-alertas";

	private static String bootstrapServers;
	private static WateringProducer producer;
	// mientras Kafka esté caído no se vuelve a intentar hasta esta hora, para no dejar colgadas las peticiones
	private static volatile long proximoIntento = 0;

	// el productor se crea la primera vez que hace falta, así la API arranca aunque Kafka todavía no esté
	private static synchronized WateringProducer obtenerProducer() {
		if (producer == null) {
			try {
				producer = new WateringProducer(bootstrapServers);
			} catch (Exception e) {
				System.err.println("[API] Imposible conectar con Kafka: " + e.getMessage());
			}
		}
		return producer;
	}

	// manda la trama a Central por Kafka; devuelve false si no se ha podido publicar
	public static boolean notificarCentral(String trama) {
		if (System.currentTimeMillis() < proximoIntento) {
			return false;
		}
		WateringProducer p = obtenerProducer();
		if (p != null && p.send(TOPIC_ALERTAS, trama)) {
			return true;
		}
		proximoIntento = System.currentTimeMillis() + 10000;
		return false;
	}

	/**
	 * @param args
	 */
	public static void main(String[] args) {
		try {
			// hacen falta el puerto de la API y la ip y el puerto del broker
			if (args.length < 3) {
				System.out.println("Uso: java WM_API <puerto_api> <ip_broker> <puerto_broker>");
				System.exit(1);
			}

			int puerto = Integer.parseInt(args[0]);
			bootstrapServers = args[1] + ":" + args[2];

			// crea las tablas de la API si no existen (alertas, clima y auditoría)
			DatabaseInitializer.crearTablasApi();

			if (System.getenv("API_KEY") == null || System.getenv("API_KEY").isEmpty()) {
				System.out.println("Aviso: no hay API_KEY definida, los PUT y DELETE no piden clave.");
			}

			// arranca el servidor REST
			ApiRest.iniciar(puerto);
			System.out.println("API_Central escuchando en http://localhost:" + puerto);
		}
		catch(Exception e)
		{
			System.out.println("Error: " + e.toString());
		}
	}
}

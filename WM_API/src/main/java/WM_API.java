public class WM_API {

	// productor de Kafka compartido, lo usan los endpoints que avisan a Central
	public static WateringProducer producer;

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
			String bootstrapServers = args[1] + ":" + args[2];

			// crea las tablas de la API si no existen (alertas, clima y auditoría)
			DatabaseInitializer.crearTablasApi();

			// productor de Kafka para avisar a Central de las alertas
			producer = new WateringProducer(bootstrapServers);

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

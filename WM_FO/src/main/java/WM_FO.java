import java.io.*;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;


public class WM_FO {

	private static String id_operador = "";
	// estaciones en las que este operario tiene un riego en marcha; solo de esas se imprime la telemetría
	private static final Set<String> estacionesActivas = ConcurrentHashMap.newKeySet();
	// último listado de estaciones recibido de Central (id -> estado y ubicación)
	private static final Map<String, String> estaciones = new TreeMap<>();
	// estación cuyo fin está esperando el modo fichero
	private static volatile String esperandoWS = null;
	// se libera cuando llega el fin o la denegación de la petición que se está esperando
	private static volatile CountDownLatch conclusion = null;
	// momento de la última respuesta de Central, para detectar que no contesta
	private static volatile long ultimaRespuesta = 0;

	public static void main(String [] args) {
		// hacen falta la ip y el puerto del broker y el id del operario; el fichero de servicios es opcional
		if(args.length < 3) {
			System.out.println("Uso: java WM_FO <ip_broker> <puerto_broker> <id_operador> [fichero_servicios]");
            System.exit(-1);
		}

		String ruta_fichero = "";
		if(args.length > 3) {
			ruta_fichero = args[3];
		}

		String ip_broker = args[0];
		String puerto_broker = args[1];
		String id_operador = args[2];
		WM_FO.id_operador = id_operador;


		// Configuración del Productor de Kafka para enviar peticiones a la Central
        String bootstrapServers = ip_broker + ":" + puerto_broker;

        WateringProducer producer = new WateringProducer(bootstrapServers);

        // el grupo es fijo por operario (fo-<id>): si se cierra y se vuelve a abrir, Kafka le entrega lo que no había leído
        ListenerKafka consumer = new ListenerKafka(bootstrapServers,
        		Arrays.asList("water-responses-topic", "wm-telemetria-fo", "wm-estaciones"), WM_FO::procesarMensaje, "fo-" + id_operador);


        // Crear un hilo para inicializar el consumidor
        Thread threadConsumer = new Thread(consumer);
    	threadConsumer.setDaemon(true);
    	threadConsumer.start();

    	System.out.println("Operario " + id_operador + " conectado al broker " + bootstrapServers);
    	// se espera a que el consumidor esté suscrito antes de pedir nada, para no perder la respuesta
    	if (!consumer.esperarListo(20000)) {
    		System.out.println("Aviso: no se ha podido suscribir a Kafka todavía; las respuestas pueden tardar.");
    	}

    	// si se pasó un fichero se procesan primero sus peticiones y después se pasa al modo interactivo
    	if (!ruta_fichero.isEmpty()) {
    		procesarFicheroServicios(producer, id_operador, ruta_fichero);
    	}
    	procesarModoInteractivo(producer, id_operador);

    	consumer.stop();
    	producer.close();

	}


	// se llama por cada mensaje de Kafka: listado de estaciones, respuestas de Central y telemetría
	private static void procesarMensaje(String topic, String mensaje) {
		String[] partes = mensaje.split("#", 5);

		if (topic.equals("wm-estaciones") && partes[0].equals("ESTACIONES") && partes.length >= 2) {
			synchronized (estaciones) {
				estaciones.clear();
				for (String e : mensaje.substring("ESTACIONES#".length()).split(";")) {
					String[] campos = e.split(":", 3);
					if (campos.length == 3) {
						estaciones.put(campos[0], campos[1] + " - " + campos[2]);
					}
				}
			}

		} else if (topic.equals("water-responses-topic") && partes[0].equals("RESPONSE") && partes.length >= 5) {
			// las respuestas dirigidas a otros operarios se ignoran
			if (!partes[1].equals(id_operador)) {
				return;
			}
			String ws = partes[2];
			String resultado = partes[3];
			ultimaRespuesta = System.currentTimeMillis();
			System.out.println("\n==================== [" + id_operador + "] " + ws + ": " + etiqueta(resultado) + " ====================");
			System.out.println("[CENTRAL -> " + id_operador + "] " + partes[4]);

			// con el riego autorizado se empieza a mostrar la telemetría de esa estación
			if (resultado.equals("AUTHORIZED")) {
				estacionesActivas.add(ws);
			}

			// tanto si se deniega como si termina ya no hay riego; se avisa al modo fichero por si estaba esperando
			if (resultado.equals("DENIED") || resultado.equals("FINISHED")) {
				estacionesActivas.remove(ws);
				if (ws.equals(esperandoWS) && conclusion != null) {
					conclusion.countDown();
				}
			}

		} else if (topic.equals("wm-telemetria-fo") && partes[0].equals("METRICS") && partes.length >= 5) {
			// solo se imprime la telemetría de las estaciones donde este operario está regando
			String[] m = mensaje.split("#");
			if (m[2].equals("WATERING") && m.length >= 6 && estacionesActivas.contains(m[1])) {
				System.out.println("   [" + m[1] + "] Regando | caudal " + m[3] + " L/min | acumulado " + m[4] + " L | " + m[5] + " s");
			}
		}
	}

	/**
     * Lee las solicitudes de un fichero, envía la primera, espera su conclusión,
     * descansa 4 segundos y procesa la siguiente.
     */
	private static void procesarFicheroServicios(WateringProducer producer, String idOperador, String rutaFichero) {
        System.out.println("Leyendo servicios en el fichero: " + rutaFichero);

        try (BufferedReader br = new BufferedReader(new FileReader(rutaFichero))) {
            String linea;
            while ((linea = br.readLine()) != null) {
                linea = linea.trim();
                // se saltan las líneas vacías y los comentarios
                if (linea.isEmpty() || linea.startsWith("#")) continue;

                // vale tanto estacion#segundos como estacion,segundos
                String[] partes = linea.contains("#") ? linea.split("#") : linea.split(",");
                if (partes.length < 2) continue;

                try {
                    String idEstacion = partes[0].trim();
                    int duracion = Integer.parseInt(partes[1].trim());

                    // Enviar la petición a la central con Kafka
                    esperandoWS = idEstacion;
                    conclusion = new CountDownLatch(1);
                    solicitarSuministro(producer, idOperador, idEstacion, duracion);

                    System.out.println("Esperando conclusión del servicio (" + duracion + "s) y pausa de 4s...");
                    // espera a que acabe el riego, con 30 s de margen sobre la duración pedida
                    if (!conclusion.await(duracion + 30L, TimeUnit.SECONDS)) {
                        System.out.println("No se ha recibido la conclusión del servicio en " + idEstacion + ". Se continúa.");
                    }
                    esperandoWS = null;
                    Thread.sleep(4000);
                } catch (NumberFormatException e) {
                    System.err.println("Línea ignorada (duración no válida): " + linea);
                }
            }
        } catch (IOException | InterruptedException e) {
            System.err.println("Error: " + e.getMessage());
        }
    }

    /**
     * Permite solicitar un suministro de forma puntual mediante la consola.
     */
	private static void procesarModoInteractivo(WateringProducer producer, String idOperador) {
        Scanner scanner = new Scanner(System.in);
        System.out.println("\n--- Modo Interactivo Field Operator (" + idOperador + ") ---");
        System.out.println("Introduce las peticiones en formato: <idWS>#<duracion_segundos>");
        System.out.println("Escribe 'lista' para ver las estaciones o 'salir' para terminar.");
        System.out.println("Altas: alta_operario#<FO-xx>#<nombre> | alta_estacion#<WS-xx>#<ubicación>");

        while (true) {
            System.out.print("\nWM_FO> ");
            if (!scanner.hasNextLine()) break;
            String entrada = scanner.nextLine().trim();
            if (entrada.equalsIgnoreCase("salir")) break;

            // 'lista' enseña las estaciones que ha publicado Central
            if (entrada.equalsIgnoreCase("lista")) {
                mostrarEstaciones();
                continue;
            }

            // altas por Kafka: alta_operario#FO-xx#nombre y alta_estacion#WS-xx#ubicación
            String minus = entrada.toLowerCase();
            if (minus.startsWith("alta_operario#") || minus.startsWith("alta_estacion#")) {
                String[] alta = entrada.split("#", 3);
                if (alta.length < 3 || alta[1].trim().isEmpty() || alta[2].trim().isEmpty()) {
                    System.out.println("Formato: alta_operario#<FO-xx>#<nombre> | alta_estacion#<WS-xx>#<ubicación>");
                } else {
                    String tipo = alta[0].equalsIgnoreCase("alta_operario") ? "ALTA_OPERARIO" : "ALTA_ESTACION";
                    enviarIp(producer, idOperador);
                    producer.send("water-requests-topic", tipo + "#" + idOperador + "#" + alta[1].trim() + "#" + alta[2].trim());
                }
                continue;
            }

            String[] partes = entrada.contains("#") ? entrada.split("#") : entrada.split(",");
            if (partes.length >= 2) {
                try {
                    String idEstacion = partes[0].trim();
                    int duracion = Integer.parseInt(partes[1].trim());

                    solicitarSuministro(producer, idOperador, idEstacion, duracion);
                } catch (NumberFormatException e) {
                    System.out.println("Error: La duración debe ser un número entero.");
                }
            } else if (!entrada.isEmpty()) {
                System.out.println("Formato incorrecto. Utiliza: <idWS>#<duracion>");
            }
        }
        scanner.close();
    }

    // texto que se imprime para cada tipo de respuesta de Central
    private static String etiqueta(String resultado) {
        switch (resultado) {
            case "CHECKING": return "COMPROBANDO LA PETICIÓN";
            case "AUTHORIZED": return "RIEGO AUTORIZADO";
            case "DENIED": return "PETICIÓN DENEGADA";
            case "FINISHED": return "RIEGO FINALIZADO";
            case "REGISTERED": return "ALTA REALIZADA";
            default: return resultado;
        }
    }

    // imprime la tabla de estaciones con el último listado recibido
    private static void mostrarEstaciones() {
        synchronized (estaciones) {
            if (estaciones.isEmpty()) {
                System.out.println("Todavía no se ha recibido el listado de estaciones de CENTRAL.");
                return;
            }
            System.out.println(String.format("  %-7s %-20s %s", "ID", "ESTADO", "UBICACIÓN"));
            for (Map.Entry<String, String> e : estaciones.entrySet()) {
                String v = e.getValue();
                int corte = v.indexOf(" - ");
                String estado = corte >= 0 ? v.substring(0, corte) : v;
                String ubicacion = corte >= 0 ? v.substring(corte + 3) : "";
                System.out.println(String.format("  %-7s %-20s %s", e.getKey(), estado.replace("_", " "), ubicacion));
            }
        }
    }


    // Central no puede saber la IP de quien publica en Kafka, así que se la manda el operario
    // dentro de Docker se indica con la variable FO_IP (la IP del ordenador, no la del contenedor)
    private static void enviarIp(WateringProducer producer, String idOperador)
    {
    	try {
    		String ip = System.getenv().getOrDefault("FO_IP", java.net.InetAddress.getLocalHost().getHostAddress());
    		producer.send("water-requests-topic", "IP_OPERARIO#" + idOperador + "#" + ip);
    	} catch (java.net.UnknownHostException e) {
    		System.out.println("Aviso: no se ha podido averiguar la IP: " + e.getMessage());
    	}
    }

    // publica la petición de riego en Kafka y vigila que Central conteste
    public static void solicitarSuministro(WateringProducer producer, String idOperador, String idWS, int duracionSegundos)
    {
    	System.out.println("[" + idOperador + "]" + " Enviando solicitud de riego a " + idWS + " (" + duracionSegundos + "s)");
    	estacionesActivas.add(idWS);
    	String mensaje = "REQUEST_WATERING#" + idWS + "#" + idOperador + "#" + duracionSegundos;
    	final long enviado = System.currentTimeMillis();
    	enviarIp(producer, idOperador);
    	producer.send("water-requests-topic", mensaje);
    	// si en 8 s no llega ninguna respuesta se avisa de que Central no contesta
    	new Thread(() -> {
    		try {
    			Thread.sleep(8000);
    		} catch (InterruptedException e) {
    			return;
    		}
    		if (ultimaRespuesta < enviado) {
    			System.out.println("\n[" + idOperador + "] Imposible conectar con WM_Central: no hay respuesta a la solicitud de " + idWS);
    			estacionesActivas.remove(idWS);
    			if (idWS.equals(esperandoWS) && conclusion != null) {
    				conclusion.countDown();
    			}
    		}
    	}).start();
    }


}

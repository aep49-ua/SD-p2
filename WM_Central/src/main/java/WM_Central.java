import java.io.FileInputStream;
import java.net.*;
import java.security.KeyStore;
import java.util.List;
import java.util.Scanner;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

public class WM_Central {

	// productor de Kafka compartido, lo usan el panel, los hilos de cada estación y la consola
	public static WateringProducer producer;

	// lanza una orden (START, BLOCK o ACTIVATE) sobre una estación o sobre todas; la usan el panel web y la consola de Central
	public static String ejecutarComando(String accion, String idWS, int duracion) {
		try {
			// con TODAS se repite la orden estación por estación y se juntan las respuestas
			if (idWS.equalsIgnoreCase("TODAS")) {
				StringBuilder sb = new StringBuilder();
				for (String[] e : EstacionDAO.listarEstaciones()) {
					if (sb.length() > 0) {
						sb.append(" | ");
					}
					sb.append(ejecutarComando(accion, e[0], duracion));
				}
				return sb.toString();
			}

			// el estado actual decide si la orden se puede cumplir
			String estado = EstacionDAO.obtenerEstado(idWS);

			// Central no riega directamente: pide el riego por Kafka como si fuera un operario más
			if (accion.equals("START")) {
				producer.send("water-requests-topic", "REQUEST_WATERING#" + idWS + "#CENTRAL#" + duracion);
				return "Solicitud de riego enviada para " + idWS + " (" + duracion + " s)";

			} else if (accion.equals("BLOCK")) {
				// una estación desconectada no recibiría la orden, así que no se bloquea
				if (estado.equals("DESCONECTADA")) {
					return idWS + " está desconectada: no se puede bloquear";
				}
				// una orden manual manda sobre la alerta climática
				EstacionDAO.marcar(idWS, "bloqueo_clima", false);
				// se guarda en la BD que está fuera de servicio
				EstacionDAO.marcarFueraDeServicio(idWS, true);
				// si tiene una fuga se deja en LEAK, que manda más que el bloqueo
				if (!estado.equals("LEAK")) {
					EstacionDAO.actualizarEstado(idWS, "FUERA_DE_SERVICIO");
				}
				// se avisa a la estación por el topic de comandos
				producer.send("wm-comandos", "BLOCK#" + idWS);
				EventosCentral.add(idWS + " -> puesta Fuera de Servicio por CENTRAL");
				return idWS + " bloqueada (Fuera de Servicio)";

			} else if (accion.equals("ACTIVATE")) {
				EstacionDAO.marcar(idWS, "bloqueo_clima", false);
				// con fuga y bloqueada: se quita el bloqueo pero sigue en LEAK hasta que se resuelva la avería
				if (estado.equals("LEAK") && EstacionDAO.estaFueraDeServicio(idWS)) {
					EstacionDAO.marcarFueraDeServicio(idWS, false);
					producer.send("wm-comandos", "ACTIVATE#" + idWS);
					EventosCentral.add(idWS + " -> activada por CENTRAL (quedará DISPONIBLE al resolver la fuga)");
					return idWS + " activada: quedará DISPONIBLE al resolver la fuga";
				}
				// solo se puede activar lo que está fuera de servicio
				if (!estado.equals("FUERA_DE_SERVICIO")) {
					return idWS + " no está Fuera de Servicio (estado actual: " + estado + ")";
				}
				EstacionDAO.marcarFueraDeServicio(idWS, false);
				EstacionDAO.actualizarEstado(idWS, "DISPONIBLE");
				producer.send("wm-comandos", "ACTIVATE#" + idWS);
				EventosCentral.add(idWS + " -> activada por CENTRAL");
				return idWS + " activada (DISPONIBLE)";
			}
			return "Orden desconocida: " + accion;
		} catch (Exception e) {
			System.err.println(e.getMessage());
			return "Error: " + e.getMessage();
		}
	}

	// restaura (revoca) las claves de una estación: queda Fuera de Servicio y no se puede comunicar hasta que su monitor se autentique otra vez desde su menú
	public static String ejecutarRevocar(String idWS) {
		try {
			if (Seguridad.claveDe(idWS) == null) {
				return idWS + " no tiene claves que revocar";
			}
			String estado = EstacionDAO.obtenerEstado(idWS);
			if (estado.equals("DESCONECTADA")) {
				// no se le puede avisar: queda anotado para cuando se conecte
				EstacionDAO.marcarFueraDeServicio(idWS, true);
			} else {
				// el bloqueo de abajo es como una orden manual: se recuerda si había alerta para no perderla
				boolean porClima = EstacionDAO.tieneMarca(idWS, "bloqueo_clima");
				// se bloquea mientras todavía hay clave para avisarla, y se espera a que cierre el riego si lo había
				ejecutarComando("BLOCK", idWS, 0);
				Thread.sleep(2000);
				EstacionDAO.marcar(idWS, "bloqueo_clima", porClima);
			}
			EstacionDAO.marcar(idWS, "revocada", true);
			Seguridad.revocar(idWS);
			EventosCentral.auditar(null, "CENTRAL", "CLAVE_REVOCADA", "Claves de " + idWS + " revocadas. " + idWS + " Fuera de Servicio hasta que se autentique de nuevo");
			return "Claves de " + idWS + " revocadas. Queda Fuera de Servicio hasta que WM_WS_M se autentique de nuevo";
		} catch (Exception e) {
			System.err.println(e.getMessage());
			return "Error: " + e.getMessage();
		}
	}

	// socket servidor seguro (TLS) para los monitores; el certificado de Central lo genera certs/generar_certificados
	private static ServerSocket crearSocketSeguro(int puerto) throws Exception {
		String ruta = System.getenv().getOrDefault("CENTRAL_KEYSTORE", "central-keystore.p12");
		char[] password = System.getenv().getOrDefault("CERT_PASSWORD", "passwordCertificados").toCharArray();

		KeyStore keyStore = KeyStore.getInstance("PKCS12");
		try (FileInputStream fis = new FileInputStream(ruta)) {
			keyStore.load(fis, password);
		}
		KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		kmf.init(keyStore, password);

		SSLContext contexto = SSLContext.getInstance("TLS");
		contexto.init(kmf.getKeyManagers(), null, null);
		return contexto.getServerSocketFactory().createServerSocket(puerto);
	}

	// da de alta un operario ("OPERARIO") o una estación ("ESTACION"); la usan la consola de Central y los operarios por Kafka
	// devuelve {resultado, mensaje}: resultado es REGISTERED si se ha dado de alta o DENIED si no
	public static String[] ejecutarAlta(String tipo, String id, String dato) {
		id = id == null ? "" : id.trim();
		dato = dato == null ? "" : dato.trim();
		try {
			if (tipo.equals("OPERARIO")) {
				if (!id.startsWith("FO-") || id.length() <= 3) {
					return new String[] {"DENIED", "El id del operario debe tener el formato FO-xx"};
				}
				if (dato.isEmpty()) {
					return new String[] {"DENIED", "Falta el nombre del operario"};
				}
				if (EstacionDAO.registrarOperario(id, dato)) {
					EventosCentral.add("Operario " + id + " (" + dato + ") dado de alta");
					return new String[] {"REGISTERED", "Operario " + id + " dado de alta"};
				}
				return new String[] {"DENIED", "El operario " + id + " ya existe"};

			} else if (tipo.equals("ESTACION")) {
				if (!id.startsWith("WS-") || id.length() <= 3) {
					return new String[] {"DENIED", "El id de la estación debe tener el formato WS-xx"};
				}
				if (dato.isEmpty()) {
					return new String[] {"DENIED", "Falta la ubicación de la estación"};
				}
				if (EstacionDAO.altaEstacion(id, dato)) {
					EventosCentral.add("Estación " + id + " (" + dato + ") dada de alta. DESCONECTADA hasta que se conecte su monitor");
					return new String[] {"REGISTERED", "Estación " + id + " dada de alta (DESCONECTADA hasta que se conecte)"};
				}
				return new String[] {"DENIED", "La estación " + id + " ya existe"};
			}
			return new String[] {"DENIED", "Tipo de alta desconocido: " + tipo};
		} catch (Exception e) {
			System.err.println(e.getMessage());
			return new String[] {"DENIED", "Error: " + e.getMessage()};
		}
	}

	// aplica una alerta climática que llega de API_Central por Kafka: activa == true la empieza y false la termina
	// una estación que está regando no se interrumpe: termina el riego y entonces queda Fuera de Servicio
	public static void ejecutarAlertaClima(String idWS, String motivo, String temperatura, boolean activa) {
		try {
			String estado = EstacionDAO.obtenerEstado(idWS);

			if (activa) {
				// si ya estaba bloqueada a mano se deja como está, y no la reactivará el fin de la alerta
				if (EstacionDAO.estaFueraDeServicio(idWS)) {
					// si lo está por una revocación, se anota la alerta para que no se reactive al autenticarse
					if (EstacionDAO.tieneMarca(idWS, "revocada")) {
						EstacionDAO.marcar(idWS, "bloqueo_clima", true);
					}
					EventosCentral.add(idWS + " -> alerta climática " + motivo + ": ya estaba Fuera de Servicio");
					return;
				}
				EventosCentral.add(idWS + " -> alerta climática " + motivo + " (" + temperatura + " °C)");
				if (estado.equals("REGANDO") || estado.equals("DESCONECTADA")) {
					// solo se anota el bloqueo: queda Fuera de Servicio al acabar el riego o al reconectarse
					EstacionDAO.marcarFueraDeServicio(idWS, true);
				} else {
					ejecutarComando("BLOCK", idWS, 0);
				}
				EstacionDAO.marcar(idWS, "bloqueo_clima", true);

			} else if (EstacionDAO.tieneMarca(idWS, "bloqueo_clima")) {
				EstacionDAO.marcar(idWS, "bloqueo_clima", false);
				EventosCentral.add(idWS + " -> fin de la alerta climática");
				// con las claves revocadas sigue Fuera de Servicio hasta que se autentique
				if (EstacionDAO.tieneMarca(idWS, "revocada")) {
					return;
				}
				if (estado.equals("REGANDO") || estado.equals("DESCONECTADA")) {
					// todavía no había llegado a bloquearse: basta con quitar la marca
					EstacionDAO.marcarFueraDeServicio(idWS, false);
				} else {
					ejecutarComando("ACTIVATE", idWS, 0);
				}
			}
		} catch (Exception e) {
			System.err.println(e.getMessage());
		}
	}

	/**
	 * @param args
	 */
	@SuppressWarnings("resource")
	public static void main(String[] args) {
		String puerto = "";
		String ipBroker = "";
		String puertoBroker = "";

		try {
			// hacen falta el puerto, la ip y el puerto del broker; el del panel web es opcional
			if (args.length < 3) {
				System.out.println("Uso: java WM_Central <puerto_servidor> <ip_broker> <puerto_broker> [puerto_panel_web]");
				System.exit(1);
			}

			puerto = args[0];
			ipBroker = args[1];
			puertoBroker = args[2];
			String bootstrapServers = ipBroker + ":" + puertoBroker;

			// el panel va por el 8080 salvo que se cambie por argumento o por la variable PORT
			int puertoWeb = 8080;
			if (args.length > 3) {
				puertoWeb = Integer.parseInt(args[3]);
			} else if (System.getenv("PORT") != null) {
				puertoWeb = Integer.parseInt(System.getenv("PORT"));
			}

			// crea las tablas y los datos iniciales si la BD no existe
			DatabaseInitializer.crearBaseDeDatos();
			// al arrancar no se sabe quién sigue vivo, así que todas empiezan desconectadas hasta que se registren
			EstacionDAO.marcarTodasDesconectadas();
			EventosCentral.add("CENTRAL iniciada. Esperando estaciones...");

			// productor y consumidor de Kafka; el consumidor va en su propio hilo
			producer = new WateringProducer(bootstrapServers);
			WateringConsumer consumer = new WateringConsumer(bootstrapServers, "central-group", producer);

			new Thread(consumer).start();

			// arranca el panel web
			PanelWeb.iniciar(puertoWeb);

			// cada 3 s publica en wm-estaciones el listado de estaciones con su estado
			Thread publicador = new Thread(() -> {
				while (true) {
					try {
						StringBuilder sb = new StringBuilder("ESTACIONES#");
						List<String[]> estaciones = EstacionDAO.listarEstaciones();
						for (String[] e : estaciones) {
							sb.append(e[0]).append(':').append(e[2]).append(':').append(e[1]).append(';');
						}
						producer.send("wm-estaciones", sb.toString());
						Thread.sleep(3000);
					} catch (InterruptedException ie) {
						return;
					} catch (Exception e) {
						System.err.println("[Central] No se pudo publicar el listado de estaciones: " + e.getMessage());
						try { Thread.sleep(3000); } catch (InterruptedException ie) { return; }
					}
				}
			});
			publicador.setDaemon(true);
			publicador.start();

			// latido cada 3 s en su propio hilo, para que un Kafka caído no lo pare
			Thread latido = new Thread(() -> {
				while (true) {
					EventosCentral.latido();
					try { Thread.sleep(3000); } catch (InterruptedException ie) { return; }
				}
			});
			latido.setDaemon(true);
			latido.start();

			// vigilante de riegos: si una estación riega pero lleva más de 8 s sin dar señales, se cierra el riego como interrumpido y se avisa al operario
			Thread vigilante = new Thread(() -> {
				try {
					// margen al arrancar para que las estaciones tengan tiempo de conectarse
					Thread.sleep(15000);
					while (true) {
						try {
							for (String id : EstacionDAO.riegosAbandonados(8)) {
								String operario = EstacionDAO.finalizarRiego(id, "INTERRUMPIDO_LEAK", EstacionDAO.obtenerVolumen(id), -1);
								EstacionDAO.actualizarEstadoSi(id, "DESCONECTADA", "REGANDO");
								EventosCentral.add(id + " -> riego interrumpido: sin noticias de la estación");
								if (operario != null) {
									producer.notificarOperario(operario, id, "FINISHED", "Riego interrumpido: estacion sin respuesta");
								}
							}
						} catch (Exception e) {
							System.err.println("[Central] Error en el vigilante de riegos: " + e.getMessage());
						}
						Thread.sleep(3000);
					}
				} catch (InterruptedException ie) {
					return;
				}
			});
			vigilante.setDaemon(true);
			vigilante.start();

			// consola de Central: START#ws#segundos, BLOCK#ws, ACTIVATE#ws y REVOCAR#ws (restaura las claves), igual que los botones del panel
			new Thread(() -> {
				Scanner scanner = new Scanner(System.in);
				while (scanner.hasNextLine()) {
					String entrada = scanner.nextLine().trim();
					String[] partes = entrada.split("#");
					String comando = partes[0].toUpperCase();

					try {
						if (comando.equals("START") && partes.length >= 3) {
							System.out.println(ejecutarComando("START", partes[1].trim(), Integer.parseInt(partes[2].trim())));

						} else if (comando.equals("BLOCK") && partes.length >= 2) {
							System.out.println(ejecutarComando("BLOCK", partes[1].trim(), 0));

						} else if (comando.equals("ACTIVATE") && partes.length >= 2) {
							System.out.println(ejecutarComando("ACTIVATE", partes[1].trim(), 0));

						} else if (comando.equals("REVOCAR") && partes.length >= 2) {
							System.out.println(ejecutarRevocar(partes[1].trim()));

						} else if (comando.equals("ALTA_OPERARIO") && partes.length >= 3) {
							System.out.println(ejecutarAlta("OPERARIO", partes[1], partes[2])[1]);

						} else if (comando.equals("ALTA_ESTACION") && partes.length >= 3) {
							System.out.println(ejecutarAlta("ESTACION", partes[1], partes[2])[1]);

						} else if (!entrada.isEmpty()) {
							System.out.println("Órdenes: START#<ws|TODAS>#<segundos> | BLOCK#<ws|TODAS> | ACTIVATE#<ws|TODAS> | REVOCAR#<ws> | ALTA_OPERARIO#<FO-xx>#<nombre> | ALTA_ESTACION#<WS-xx>#<ubicación>");
						}
					} catch (NumberFormatException e) {
						System.out.println("La duración debe ser un número entero.");
					}
				}
			}).start();

			// socket servidor seguro (TLS) donde se conectan los monitores de las estaciones
			ServerSocket skServidor = crearSocketSeguro(Integer.parseInt(puerto));
			System.out.println("Escucho el puerto " + puerto + " (TLS)");
			System.out.println("Panel web en http://localhost:" + puertoWeb);

			/*
			* Mantenemos la comunicacion con el cliente
			*/
			for(;;)
			{
				/*
				* Se espera un cliente que quiera conectarse
				*/
				Socket skCliente = skServidor.accept();
				System.out.println("Sirviendo cliente...");

				// un hilo por cada estación conectada
				Thread t = new HiloWM(skCliente);
				t.start();
			}
		}
		catch(Exception e)
		{
			System.out.println("Error: " + e.toString());
		}
	}
}

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;

public class WateringProducer implements AutoCloseable {

    private final KafkaProducer<String, String> producer;

    public WateringProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // tiempos cortos para que, si Kafka no está, el error salga en pocos segundos y no se quede colgado
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");

        this.producer = new KafkaProducer<>(props);
    }

    // orden START para la estación, por el topic de comandos
    public void enviarOrdenStart(String idEstacion, String idOperador, int duracion) {
        String orden = String.format("START#%s#%s#%d", idEstacion, idOperador, duracion);
        send("wm-comandos", orden);
    }

    // respuesta para un operario concreto, por water-responses-topic
    public void notificarOperario(String idOperador, String idEstacion, String resultado, String motivo) {
        String mensaje = String.format("RESPONSE#%s#%s#%s#%s", idOperador, idEstacion, resultado, motivo);
        send("water-responses-topic", mensaje);
    }

    // lo que Central manda a una estación (órdenes y respuestas a su riego manual) se cifra con la clave de esa estación
    // devuelve null si la estación no tiene clave (revocada o sin autenticar): entonces no se envía nada
    private String cifrarParaEstacion(String topic, String payload) {
        String[] p = payload.split("#");
        String ws = null;
        if (topic.equals("wm-comandos") && p.length >= 2) {
            ws = p[1];
        } else if (topic.equals("water-responses-topic") && p.length >= 3 && p[0].equals("RESPONSE") && p[1].equals("MANUAL")) {
            ws = p[2];
        }
        // lo demás (operarios FO, listado de estaciones...) no se cifra
        if (ws == null) {
            return payload;
        }
        String cifrado = Seguridad.cifrarMensaje(ws, payload);
        if (cifrado == null) {
            EventosCentral.auditar(null, "CENTRAL", "ERROR_CIFRADO", ws + " no disponible. " + ws + " fuera de servicio: sin claves de cifrado");
        }
        return cifrado;
    }

    // envía el mensaje y hace flush; si falla se muestra el error por pantalla
    public void send(String topic, String claro) {
        String payload = cifrarParaEstacion(topic, claro);
        if (payload == null) {
            return;
        }
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, payload);
        producer.send(record, new Callback() {
            @Override
            public void onCompletion(RecordMetadata metadata, Exception exception) {
                if (exception != null) {
                    System.err.println("[PRODUCER ERROR] Imposible conectar con Kafka. No se pudo publicar en " + topic + ": " + exception.getMessage());
                } else if (!topic.equals("wm-telemetria") && !topic.equals("wm-telemetria-fo") && !topic.equals("wm-estaciones")) {
                    // la telemetría y el listado de estaciones son muy frecuentes, así que no se imprimen
                    System.out.println("[KAFKA PUB] -> Tópico: " + metadata.topic() + " | Trama: " + claro + (payload.equals(claro) ? "" : " (cifrada)"));
                }
            }
        });
        producer.flush();
    }

    @Override
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }
}
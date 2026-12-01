import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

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

    // publica el mensaje y espera la confirmación; devuelve false si Kafka no responde, para que la API pueda contestar con error
    public boolean send(String topic, String payload) {
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, payload);
            RecordMetadata metadata = producer.send(record).get(12, TimeUnit.SECONDS);
            System.out.println("[KAFKA PUB] -> Tópico: " + metadata.topic() + " | Trama: " + payload);
            return true;
        } catch (Exception e) {
            System.err.println("[PRODUCER ERROR] Imposible conectar con Kafka. No se pudo publicar en " + topic + ": " + e.getMessage());
            return false;
        }
    }

    @Override
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }
}

import java.util.Base64;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

// Compilé une fois dans la JVM de Spark. Aucun message n'est du code source.
public final class AlertBatch {
    public int publish(KafkaProducer producer, String topic, String payload) throws Exception {
        String[] rows = payload.split("\n");
        Future[] receipts = new Future[rows.length];
        for (int i = 0; i < rows.length; i++) {
            int split = rows[i].indexOf('\t');
            String key = new String(Base64.getDecoder().decode(rows[i].substring(0, split)),
                                    StandardCharsets.UTF_8);
            receipts[i] = producer.send(new ProducerRecord(topic, key, rows[i].substring(split + 1)));
        }
        for (int i = 0; i < receipts.length; i++) {
            receipts[i].get();
        }
        return receipts.length;
    }
}

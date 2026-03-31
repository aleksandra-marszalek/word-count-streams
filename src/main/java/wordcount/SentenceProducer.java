package wordcount;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Publishes a random sentence to the {@value Topics#SENTENCES} topic every two seconds.
 *
 * <p>Messages are unkeyed (null key); partition assignment is left to the default
 * round-robin partitioner. Each value is a plain English sentence that
 * {@link WordCountStreams} will tokenise and count.
 */
public class SentenceProducer {

    private static final List<String> SENTENCES = List.of(
            "the cat sat on the mat",
            "the cat sat on the hat",
            "a dog and a cat are friends",
            "kafka streams is fun to learn",
            "kafka is a distributed event streaming platform",
            "streams make data processing simple",
            "the quick brown fox jumps over the lazy dog",
            "to be or not to be that is the question",
            "all that glitters is not gold",
            "a cat a cat my kingdom for a cat"
    );

    /**
     * Starts the producer loop. Runs until the process is interrupted.
     *
     * @param args command-line arguments (unused)
     * @throws InterruptedException if the thread is interrupted while sleeping between sends
     */
    public static void main(String[] args) throws InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,      Config.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            Random random = new Random();

            System.out.println("Sentence Producer started — writing to '" + Topics.SENTENCES + "'");
            System.out.println("Press Ctrl+C to stop.\n");

            while (true) {
                String sentence = SENTENCES.get(random.nextInt(SENTENCES.size()));

                producer.send(
                        new ProducerRecord<>(Topics.SENTENCES, sentence),
                        (metadata, ex) -> {
                            if (ex != null) {
                                System.err.println("Send failed: " + ex.getMessage());
                            } else {
                                System.out.println("Sent: \"" + sentence + "\"");
                            }
                        }
                );

                TimeUnit.SECONDS.sleep(2);
            }
        }
    }
}

package wordcount;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Consumes word-count updates from the {@value Topics#WORD_COUNTS} topic and
 * prints a live top-10 leaderboard to standard output.
 *
 * <p>Each record on the topic is a KTable changelog entry where the key is a word
 * and the value is its latest cumulative count. A local {@link TreeMap} mirrors
 * the current state so the leaderboard can be re-rendered on every batch of updates.
 */
public class WordCountConsumer {

    private static final String GROUP_ID = "word-count-printer";

    /**
     * Starts the consumer loop. Runs until the process is interrupted.
     *
     * @param args command-line arguments (unused)
     */
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,        Config.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,                 GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,        "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());

        Map<String, Long> localCounts = new TreeMap<>();

        try (KafkaConsumer<String, Long> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.WORD_COUNTS));

            System.out.println("Word Count Consumer started — reading from '" + Topics.WORD_COUNTS + "'");
            System.out.println("Waiting for counts...\n");

            while (true) {
                ConsumerRecords<String, Long> records = consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, Long> record : records) {
                    localCounts.put(record.key(), record.value());
                }

                if (!records.isEmpty()) {
                    printLeaderboard(localCounts);
                }
            }
        }
    }

    /**
     * Prints the top 10 words by count, sorted descending.
     *
     * @param counts the current word-to-count map
     */
    private static void printLeaderboard(Map<String, Long> counts) {
        System.out.println("\n── Word Count Leaderboard ──────────────────");
        counts.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(10)
                .forEach(e -> System.out.printf("  %-20s %d%n", e.getKey(), e.getValue()));
        System.out.println("────────────────────────────────────────────");
    }
}

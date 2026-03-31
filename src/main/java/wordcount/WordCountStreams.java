package wordcount;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;

import java.util.Arrays;
import java.util.Properties;

/**
 * Kafka Streams application that maintains a running word count over an
 * unbounded stream of sentences.
 *
 * <p>The processing topology reads raw sentences from the
 * {@value Topics#SENTENCES} topic, tokenises each sentence into lowercase
 * words, and aggregates a cumulative count per word in a persistent state
 * store. Updated counts are continuously written to the
 * {@value Topics#WORD_COUNTS} topic as KTable changelog records.
 *
 * <pre>
 * sentences topic
 *   → flatMapValues  — split sentence into individual words
 *   → map            — rekey each record so the word becomes the message key
 *   → groupByKey     — co-locate all records for the same word
 *   → count          — stateful aggregation backed by "word-count-store"
 *   → toStream.to    — publish KTable updates to word-counts topic
 * </pre>
 */
public class WordCountStreams {

    private static final String APPLICATION_ID = "word-count-streams";

    /**
     * Configures and starts the Kafka Streams application.
     * A JVM shutdown hook ensures the streams instance is closed cleanly on exit.
     *
     * @param args command-line arguments (unused)
     */
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG,            APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,         Config.BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,   Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        buildPipeline(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        streams.start();
        System.out.println("Word Count Streams started.");
        System.out.println("  Reading from : " + Topics.SENTENCES);
        System.out.println("  Writing to   : " + Topics.WORD_COUNTS);
    }

    /**
     * Builds the word-count processing topology on the provided builder.
     *
     * @param builder the {@link StreamsBuilder} to attach the topology to
     */
    static void buildPipeline(StreamsBuilder builder) {
        KStream<String, String> sentences = builder.stream(Topics.SENTENCES);

        KStream<String, String> words = sentences
                .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")));

        KStream<String, String> wordKeys = words
                .map((key, word) -> KeyValue.pair(word, word));

        KGroupedStream<String, String> grouped = wordKeys.groupByKey();

        KTable<String, Long> counts = grouped.count(Materialized.as("word-count-store"));

        counts.toStream().to(Topics.WORD_COUNTS, Produced.with(Serdes.String(), Serdes.Long()));
    }
}

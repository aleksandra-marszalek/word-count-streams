package wordcount;

/**
 * Kafka topic name constants shared across the application.
 */
public final class Topics {

    /** Input topic — raw sentences published by {@link SentenceProducer}. */
    public static final String SENTENCES = "sentences";

    /** Output topic — running word-count updates published by {@link WordCountStreams}. */
    public static final String WORD_COUNTS = "word-counts";

    private Topics() {}
}

# Word Count — Kafka Streams

A real-time word frequency counter built with Kafka Streams. Sentences are published to a Kafka topic, split into tokens, and aggregated into a continuously updated count that is streamed to a second topic and displayed as a live leaderboard.

## Architecture

```
SentenceProducer  →  sentences topic  →  WordCountStreams  →  word-counts topic  →  WordCountConsumer
```

| Component | Role |
|---|---|
| `SentenceProducer` | Publishes a random sentence every 2 seconds |
| `WordCountStreams` | Stateful Kafka Streams pipeline — tokenises sentences and maintains per-word counts |
| `WordCountConsumer` | Reads count updates and renders a top-10 leaderboard |

## Tech stack

- Java 21
- Apache Kafka 3.7 (KRaft mode — no ZooKeeper)
- Kafka Streams
- Docker Compose

## Running locally

### 1. Start Kafka

```bash
docker compose up -d
```

### 2. Create the topics

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic sentences   --partitions 1 --replication-factor 1

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic word-counts --partitions 1 --replication-factor 1
```

### 3. Start the three components (separate terminals)

```bash
# Terminal 1 — consumer
mvn exec:java -Dexec.mainClass="wordcount.WordCountConsumer"

# Terminal 2 — streams processor
mvn exec:java -Dexec.mainClass="wordcount.WordCountStreams"

# Terminal 3 — producer
mvn exec:java -Dexec.mainClass="wordcount.SentenceProducer"
```

## Sample output

```
── Word Count Leaderboard ──────────────────
  the                  8
  cat                  5
  a                    4
  is                   3
  kafka                2
  on                   2
  sat                  2
────────────────────────────────────────────
```

## Key Kafka Streams concepts

| Concept | Where it appears |
|---|---|
| `KStream` | Raw stream of sentences read from the input topic |
| `flatMapValues` | Splits one sentence value into multiple word values |
| `map` + `KeyValue` | Rekeys each record so the word itself becomes the message key |
| `groupByKey` | Groups records by key (word) ahead of aggregation |
| `count` | Stateful aggregation — maintains a running total per word |
| `KTable` | Result of `count()` — a materialised view of word frequencies |
| `toStream().to()` | Converts KTable changelog back to a KStream and writes it to a topic |

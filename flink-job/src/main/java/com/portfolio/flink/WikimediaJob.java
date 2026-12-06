package com.portfolio.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.sql.Timestamp;
import java.time.Duration;

public class WikimediaJob {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Читаем адрес Kafka из env (для Docker: kafka:9092, для локального теста: localhost:9094)
        String kafkaBrokers = System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:9094");

        KafkaSource<WikimediaEvent> source = KafkaSource.<WikimediaEvent>builder()
                .setBootstrapServers(kafkaBrokers)
                .setTopics("wikimedia.recentchange")
                .setGroupId("flink-wikimedia-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new WikimediaEventDeserializer())
                .build();

        WatermarkStrategy<WikimediaEvent> watermarkStrategy =
                WatermarkStrategy
                        .<WikimediaEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((event, recordTimestamp) -> event.getTimestamp() * 1000L)
                        .withIdleness(Duration.ofSeconds(15));

        DataStream<WikimediaEvent> stream = env.fromSource(
                source,
                watermarkStrategy,
                "Kafka Source"
        );

        GenericCountAggregate.SerializableBotChecker<WikimediaEvent> botChecker = WikimediaEvent::isBot;

        // 1. SERVER_NAME (только .wikipedia.org)
        DataStream<WindowedResult> serverStream = stream
                .filter(e -> e.getServerName() != null && e.getServerName().endsWith(".wikipedia.org"))
                .keyBy(WikimediaEvent::getServerName)
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        new GenericCountAggregate<>("SERVER_NAME", WikimediaEvent::getServerName, botChecker),
                        new AddWindowTimeFunction()
                );

        // 2. TYPE события
        DataStream<WindowedResult> typeStream = stream
                .filter(e -> e.getType() != null)
                .keyBy(WikimediaEvent::getType)
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        new GenericCountAggregate<>("TYPE", WikimediaEvent::getType, botChecker),
                        new AddWindowTimeFunction()
                );

        // 3. NAMESPACE
        DataStream<WindowedResult> namespaceStream = stream
                .keyBy(e -> String.valueOf(e.getNamespace()))
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        new GenericCountAggregate<>("NAMESPACE", e -> String.valueOf(e.getNamespace()), botChecker),
                        new AddWindowTimeFunction()
                );

        // 4. LENGTH DELTA
        DataStream<WindowedResult> lengthStream = stream
                .filter(e -> e.getLength() != null && e.getLength().oldLength != null && e.getLength().newLength != null)
                .keyBy(e -> "ALL")
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        new LengthDeltaAggregate(),
                        new AddWindowTimeFunction()
                );

        // 5. USER
        DataStream<WindowedResult> userStream = stream
                .filter(e -> e.getUser() != null)
                .keyBy(WikimediaEvent::getUser)
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        new GenericCountAggregate<>("USER", WikimediaEvent::getUser, botChecker),
                        new AddWindowTimeFunction()
                );

        // Объединяем все 5 потоков в один
        DataStream<WindowedResult> allMetrics = serverStream.union(
                typeStream,
                namespaceStream,
                lengthStream,
                userStream
        );

        // Дублируем в консоль для отладки
        allMetrics.print();

        // Настройки подключения к Snowflake (через AWS WIF)
        String sfAccount = System.getenv("SNOWFLAKE_ACCOUNT");
        if (sfAccount != null && !sfAccount.isEmpty()) {
            String cleanAccount = sfAccount.replaceAll("\\s+", "").toLowerCase();
            String host = cleanAccount + ".snowflakecomputing" + ".com";
            String params = "user=METABASE_WIF_USER"
                    + "&role=FLINK_WRITER_ROLE"
                    + "&warehouse=WIKI_WH"
                    + "&db=WIKI_DB"
                    + "&schema=STREAMING"
                    + "&authenticator=WORKLOAD_IDENTITY"
                    + "&workloadIdentityProvider=AWS";

            String jdbcUrl = "jdbc:snowflake://" + host + "/?" + params;
            System.out.println("Connecting to Snowflake URL (len=" + jdbcUrl.length() + "): " + jdbcUrl);


            allMetrics.addSink(
                    JdbcSink.sink(
                            "INSERT INTO WIKI_DB.STREAMING.METRICS (metric_type, metric_key, total_count, bot_count, window_start, window_end) VALUES (?, ?, ?, ?, ?, ?)",
                            (statement, metric) -> {
                                statement.setString(1, metric.metricType);
                                statement.setString(2, metric.metricKey);
                                statement.setLong(3, metric.totalCount);
                                statement.setLong(4, metric.botCount);
                                statement.setTimestamp(5, new Timestamp(metric.windowStart));
                                statement.setTimestamp(6, new Timestamp(metric.windowEnd));
                            },
                            JdbcExecutionOptions.builder()
                                    .withBatchSize(100)
                                    .withBatchIntervalMs(5000)
                                    .withMaxRetries(3)
                                    .build(),
                            new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                    .withUrl(jdbcUrl)
                                    .withDriverName("net.snowflake.client.jdbc.SnowflakeDriver")
                                    .build()
                    )
            ).name("Snowflake JDBC Sink");
        } else {
            System.out.println("⚠️ SNOWFLAKE_ACCOUNT не задан, запись в Snowflake отключена.");
        }

        env.execute("Wikimedia Streaming Job - All Metrics");
    }
}

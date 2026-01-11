package com.hack.aggregator.flink;

import java.time.Duration;
import java.util.Objects;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hack.aggregator.config.FlinkJobConfig;
import com.hack.aggregator.model.AggregatedVideoView;
import com.hack.aggregator.model.VideoViewEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "video.views", name = "job-enabled", havingValue = "true")
public class VideoViewsAggregationJob implements CommandLineRunner {

    private final FlinkJobConfig config;

    private static final ObjectMapper mapper = new ObjectMapper();

    public VideoViewsAggregationJob(FlinkJobConfig config) {
        this.config = config;
    }

    @Override
    public void run(String... args) throws Exception {
        // Create environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getParallelism());
        env.getConfig().setAutoWatermarkInterval(1000L);

        log.info("Starting VideoViewsAggregationJob: parallelism={}, sourceTopic={}, aggregatedTopic={}, bootstrapServers={}",
                 env.getParallelism(), config.getTopic(), config.getAggregatedTopic(), config.getKafkaBootstrapServers());

        // Kafka source (Flink new unified source API)
        KafkaSource<VideoViewEvent> source = KafkaSource.<VideoViewEvent>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setGroupId(config.getKafkaGroupId())
                .setTopics(config.getTopic())
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new VideoViewEventDeserializationSchema())
                .build();

        DataStream<VideoViewEvent> events = env.fromSource(source,
                WatermarkStrategy
                        .<VideoViewEvent>forBoundedOutOfOrderness(java.time.Duration.ofSeconds(10))
                        .withTimestampAssigner((SerializableTimestampAssigner<VideoViewEvent>) (element, recordTimestamp) -> element.getTs()),
                "video-views-source")
                .filter(e -> e != null);


        // debug: log consumed events (INFO so it shows up with your current logging config)
        DataStream<VideoViewEvent> eventsLogged = events.map(e -> {
            log.info("Consumed: {}", e);
            return e;
        }).name("log-consume-events");

        DataStream<AggregatedVideoView> aggregates = events
                .keyBy(VideoViewEvent::getVideoId)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(15)))
                .allowedLateness(Duration.ofSeconds(10))
                .process(new CountProcessWindowFunction());

        DataStream<String> jsonAggregates = aggregates.map(avv -> {
            try {
                return mapper.writeValueAsString(avv);
            } catch (Exception e) {
                // surface serialization problems so they are visible even when debug is off
                VideoViewsAggregationJob.log.error("Serialize failed for aggregate {}: {}", avv, e.getMessage(), e);
                return null;
            }
        }).filter(Objects::nonNull);

        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(config.getAggregatedTopic())
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        aggregates.addSink(JdbcSink.sink(
                // SQL insert statement with ON CONFLICT for upsert
                "INSERT INTO video_view_counts(video_id, view_count, epoch_sec) " + "VALUES (?, ?, ?) "
                + "ON CONFLICT (video_id, epoch_sec) DO UPDATE SET view_count = EXCLUDED.view_count",

                (ps, t) -> {
                    ps.setInt(1, t.getVideoId());
                    ps.setLong(2, t.getViewCount());
                    ps.setLong(3, t.getEpochSec());
                },

                JdbcExecutionOptions.builder().withBatchSize(500)      // tune for performance
                        .withBatchIntervalMs(200).withMaxRetries(3).build(),

                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder().withUrl(config.getJdbcUrl())
                        .withDriverName(config.getJdbcDriver()).withUsername(config.getJdbcUser())
                        .withPassword(config.getJdbcPassword()).build())).name("postgres-aggregates-sink");

        jsonAggregates.sinkTo(kafkaSink).name("kafka-aggregates-sink");
        env.execute("video-views-aggregation-job");
    }


    static class CountProcessWindowFunction extends ProcessWindowFunction<VideoViewEvent, AggregatedVideoView, Integer, TimeWindow> {
        @Override
        public void process(Integer key, Context context, Iterable<VideoViewEvent> elements, Collector<AggregatedVideoView> out) {
            long count = 0L;
            for (VideoViewEvent ignored : elements) {
                count++;
            }
            long windowEndEpochSec = context.window().getEnd() / 1000L; // convert millis to seconds
            // debug: log the aggregate we are about to emit
            VideoViewsAggregationJob.log.info("Emit aggregate: key={}, count={}, windowEnd={}", key, count, windowEndEpochSec);
            out.collect(new AggregatedVideoView(key, count, windowEndEpochSec));
        }
    }
}


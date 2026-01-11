# TopK Consumer - Video Views Aggregation

Spring Boot + Apache Flink streaming application that consumes raw video view events from Kafka, performs 15 second tumbling window aggregations, and writes per-window counts into Postgres. Late events beyond 10 seconds are discarded.

## Features
- Consumes JSON events: `{\"userId\":\"uuid\",\"videoId\":97,\"ts\":1763219246520}`
- Event time processing with watermarks (bounded out-of-orderness 10s)
- Tumbling 15s event time windows with 10s allowed lateness
- Parallelism set to 10 to match Kafka partitions
- Upsert aggregation results into Postgres (table `video_view_counts`)
- Extensible, componentized design

## Configuration
Edit `src/main/resources/application.yml`:
```
video:
  views:
    kafka-bootstrap-servers: localhost:9092
    kafka-group-id: video-views-aggregator-group
    topic: video-views-topic
    parallelism: 10
    jdbc-url: jdbc:postgresql://localhost:5432/videos
    jdbc-user: postgres
    jdbc-password: postgres
    job-enabled: true
```

## Postgres Schema
Table auto-created separately (schema file provided):
```
CREATE TABLE IF NOT EXISTS video_view_counts (
  video_id INT NOT NULL,
  view_count BIGINT NOT NULL,
  epoch_sec BIGINT NOT NULL,
  PRIMARY KEY (video_id, epoch_sec)
);
```

## Build & Run
Prerequisites: Kafka topic `video-views-topic` (10 partitions), Postgres database.

```
mvn clean package
java -jar target/topk-consumer-1.0-SNAPSHOT.jar
```

## Extensibility Notes
- `VideoViewEventDeserializationSchema` isolates JSON parsing for easy evolution.
- `VideoViewsAggregationJob` encapsulates Flink pipeline. Future sinks (e.g., emitting aggregated events to another Kafka topic for Top-K) can be added after the aggregation step.
- Configuration properties prefixed with `video.views` allow externalization.

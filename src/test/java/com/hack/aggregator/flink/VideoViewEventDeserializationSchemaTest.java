package com.hack.aggregator.flink;

import com.hack.aggregator.model.VideoViewEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class VideoViewEventDeserializationSchemaTest {

    private VideoViewEventDeserializationSchema schema;
    private List<VideoViewEvent> collected;

    @BeforeEach
    void setUp() {
        schema = new VideoViewEventDeserializationSchema();
        collected = new ArrayList<>();
    }

    private void deserialize(String json) {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("video", 0, 0L, null, json.getBytes(StandardCharsets.UTF_8));
        VideoViewEvent event = schema.deserialize(record.value());
        if (event != null) {
            collected.add(event);
        }
    }

    @Test
    void validEventIsCollected() {
        deserialize("{\"userId\":\"u1\",\"videoId\":123,\"ts\":1700000000000}");
        assertEquals(1, collected.size());
        VideoViewEvent evt = collected.get(0);
        assertEquals("u1", evt.getUserId());
        assertEquals(123, evt.getVideoId());
        assertEquals(1700000000000L, evt.getTs());
    }

    @Test
    void missingTsIsDiscarded() {
        deserialize("{\"userId\":\"u1\",\"videoId\":123}");
        assertTrue(collected.isEmpty());
    }

    @Test
    void missingVideoIdIsDiscarded() {
        deserialize("{\"userId\":\"u1\",\"ts\":1700000000000}");
        assertTrue(collected.isEmpty());
    }

    @Test
    void missingUserIdIsDiscarded() {
        deserialize("{\"videoId\":123,\"ts\":1700000000000}");
        assertTrue(collected.isEmpty());
    }

    @Test
    void malformedJsonIsDiscarded() {
        deserialize("{\"userId\":\"u1\",\"videoId\":123,\"ts\":1700000000000"); // missing closing brace
        assertTrue(collected.isEmpty());
    }
}


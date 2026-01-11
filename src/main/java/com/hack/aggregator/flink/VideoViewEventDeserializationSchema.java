package com.hack.aggregator.flink;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hack.aggregator.model.VideoViewEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

@Slf4j
public class VideoViewEventDeserializationSchema implements DeserializationSchema<VideoViewEvent> {
    private static final long serialVersionUID = 1L;
    private final ObjectMapper mapper;

    public VideoViewEventDeserializationSchema() {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES, true);
    }

    @Override
    public TypeInformation<VideoViewEvent> getProducedType() {
        return TypeInformation.of(VideoViewEvent.class);
    }

    @Override
    public VideoViewEvent deserialize(byte[] message) {
        try {
            String json = new String(message);
            return mapper.readValue(json, VideoViewEvent.class);

        } catch (Exception e) {
            // Log full JSON safely
            log.error("Failed to deserialize record, skipping: {}", e);
        }

        return null;
    }

    @Override
    public boolean isEndOfStream(VideoViewEvent nextElement) {
        return false;
    }
}

package com.hack.aggregator.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

@Data
public class VideoViewEvent {
    private String userId; // UUID as string
    private Integer videoId; // use wrapper to detect null (missing field)
    private Long ts; // epoch millis, wrapper to detect missing

    @JsonCreator
    public VideoViewEvent(@JsonProperty("userId") String userId,
                          @JsonProperty("videoId") Integer videoId,
                          @JsonProperty("ts") Long ts) {
        this.userId = userId;
        this.videoId = videoId;
        this.ts = ts;
    }
}

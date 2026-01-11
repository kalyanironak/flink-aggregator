package com.hack.aggregator.model;

import lombok.Value;

@Value
public class AggregatedVideoView {
    int videoId;
    long viewCount;
    long epochSec; // window end (seconds)
}

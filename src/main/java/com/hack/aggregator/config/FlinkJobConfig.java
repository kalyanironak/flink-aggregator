package com.hack.aggregator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import lombok.Data;

@Data
@Configuration
@ConfigurationProperties(prefix = "video.views")
public class FlinkJobConfig {
    private String kafkaBootstrapServers;
    private String kafkaGroupId;
    private String topic;
    private int parallelism = 10;
    private String aggregatedTopic; // renamed from outputTopic to match application.yml
    private String jdbcUrl;
    private String jdbcUser;
    private String jdbcPassword;
    private String jdbcDriver;
    private boolean jobEnabled = true;
}

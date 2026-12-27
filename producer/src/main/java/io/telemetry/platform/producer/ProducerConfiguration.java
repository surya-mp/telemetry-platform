package io.telemetry.platform.producer;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(SyntheticEventProperties.class)
class ProducerConfiguration { }

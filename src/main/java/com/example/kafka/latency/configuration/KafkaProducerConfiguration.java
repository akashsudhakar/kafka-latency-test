package com.example.kafka.latency.configuration;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
public class KafkaProducerConfiguration {

  @Value("${spring.kafka.bootstrap-servers}")
  private String bootstrapServers;

  @Value("${kafka.producer.enable.idempotence:#{null}}")
  private Boolean enableIdempotence;

  @Value("${kafka.producer.acks:#{null}}")
  private String acks;

  @Value("${kafka.producer.retries:#{null}}")
  private Integer retries;

  @Value("${kafka.producer.metadata.max.age.ms:#{null}}")
  private Long metadataMaxAgeMs;

  @Value("${kafka.producer.metrics.sample.window.ms:#{null}}")
  private Long metricsSampleWindowMs;

  @Value("${kafka.producer.metrics.num.samples:#{null}}")
  private Integer metricsNumSamples;

  @Value("${kafka.producer.connections.max.idle.ms:#{null}}")
  private Long connectionsMaxIdleMs;

  @Bean
  public ProducerFactory<String, String> getDocumentProducerFactory() {
    final Map<String, Object> props = getProducerProperties();
    return new DefaultKafkaProducerFactory<>(props);
  }

  @Bean
  public KafkaTemplate<String, String> kafkaTemplate() {
    return new KafkaTemplate<>(getDocumentProducerFactory());
  }

  private Map<String, Object> getProducerProperties() {
    final Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    
    // Allow override of idempotence and acks for testing
    if (enableIdempotence != null) {
      props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, enableIdempotence);
    }
    if (acks != null) {
      props.put(ProducerConfig.ACKS_CONFIG, acks);
    }
    if (retries != null) {
      props.put(ProducerConfig.RETRIES_CONFIG, retries);
    }
    if (metadataMaxAgeMs != null) {
      props.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, metadataMaxAgeMs);
    }
    if (metricsSampleWindowMs != null) {
      props.put(ProducerConfig.METRICS_SAMPLE_WINDOW_MS_CONFIG, metricsSampleWindowMs);
    }
    if (metricsNumSamples != null) {
      props.put(ProducerConfig.METRICS_NUM_SAMPLES_CONFIG, metricsNumSamples);
    }
    if (connectionsMaxIdleMs != null) {
      props.put(ProducerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, connectionsMaxIdleMs);
    }

    return props;
  }
}

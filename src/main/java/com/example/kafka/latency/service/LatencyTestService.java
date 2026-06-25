package com.example.kafka.latency.service;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

@Service
public class LatencyTestService {

  @Value("${test.topic.name}")
  private String topicName;

  @Value("${test.message.size}")
  private int messageSize;

  @Value("${test.messages.per.second}")
  private int messagesPerSecond;

  @Value("${test.duration.seconds}")
  private int durationSeconds;

  private final MeterRegistry meterRegistry;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private ScheduledExecutorService scheduler;
  private AtomicInteger messageCount;
  private volatile boolean isRunning;

  public LatencyTestService(MeterRegistry meterRegistry, KafkaTemplate<String, String> kafkaTemplate) {
    this.meterRegistry = meterRegistry;
    this.kafkaTemplate = kafkaTemplate;
  }

  public void startTest(int durationOverride, int rateOverride) {
    if (isRunning) {
      throw new IllegalStateException("Test is already running");
    }

    int effectiveDuration = durationOverride > 0 ? durationOverride : durationSeconds;
    int effectiveRate = rateOverride > 0 ? rateOverride : messagesPerSecond;

    Timer latencyTimer = Timer.builder("kafka.producer.latency")
        .description("Time taken to send message to Kafka")
        .publishPercentiles(0.5, 0.95, 0.99)
        .publishPercentileHistogram()
        .register(meterRegistry);

    Counter successCounter = Counter.builder("kafka.producer.success")
        .description("Number of successful messages")
        .register(meterRegistry);

    Counter failureCounter = Counter.builder("kafka.producer.failure")
        .description("Number of failed messages")
        .register(meterRegistry);

    String message = createTestMessage(messageSize);
    long intervalMs = 1000 / effectiveRate;

    scheduler = Executors.newScheduledThreadPool(1);
    messageCount = new AtomicInteger(0);
    isRunning = true;

    final int totalMessages = effectiveRate * effectiveDuration;
    scheduler.scheduleAtFixedRate(() -> {
      if (messageCount.get() >= totalMessages) {
        stopTest();
        return;
      }

      Timer.Sample sample = Timer.start(meterRegistry);

      try {
        kafkaTemplate.send(topicName, "key-" + messageCount.get(), message)
            .whenComplete((result, ex) -> {
              sample.stop(latencyTimer);
              if (ex == null) {
                successCounter.increment();
              } else {
                failureCounter.increment();
              }
            });
        messageCount.incrementAndGet();
      } catch (Exception e) {
        failureCounter.increment();
      }
    }, 0, intervalMs, TimeUnit.MILLISECONDS);
  }

  public void stopTest() {
    if (scheduler != null) {
      scheduler.shutdown();
      isRunning = false;
    }
  }

  public boolean isRunning() {
    return isRunning;
  }

  public int getMessageCount() {
    return messageCount != null ? messageCount.get() : 0;
  }

  private String createTestMessage(int size) {
    return "x".repeat(size);
  }
}

package com.example.kafka.latency.controller;

import java.util.HashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.kafka.latency.service.LatencyTestService;

@RestController
@RequestMapping("/api/test")
public class TestController {

  @Autowired
  private LatencyTestService latencyTestService;

  @PostMapping("/start")
  public ResponseEntity<Map<String, Object>> startTest(
      @RequestParam(defaultValue = "60") int duration,
      @RequestParam(defaultValue = "100") int rate) {

    Map<String, Object> response = new HashMap<>();
    try {
      latencyTestService.startTest(duration, rate);
      response.put("status", "started");
      response.put("duration", duration);
      response.put("rate", rate);
      response.put("message", "Test started successfully");
      return ResponseEntity.ok(response);
    } catch (IllegalStateException e) {
      response.put("status", "error");
      response.put("message", e.getMessage());
      return ResponseEntity.badRequest().body(response);
    }
  }

  @PostMapping("/stop")
  public ResponseEntity<Map<String, Object>> stopTest() {
    latencyTestService.stopTest();
    Map<String, Object> response = new HashMap<>();
    response.put("status", "stopped");
    response.put("messageCount", latencyTestService.getMessageCount());
    return ResponseEntity.ok(response);
  }

  @GetMapping("/status")
  public ResponseEntity<Map<String, Object>> getStatus() {
    Map<String, Object> status = new HashMap<>();
    status.put("running", latencyTestService.isRunning());
    status.put("messageCount", latencyTestService.getMessageCount());
    return ResponseEntity.ok(status);
  }
}

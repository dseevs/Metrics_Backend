package com.example.demo.controller;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;


@Service
public class ConsumerController {
	private final Counter kafkaEventsCounter;

	public ConsumerController(MeterRegistry meterRegistry) {

//		kafkaEventsCounter = Counter.build().name("kafka_events_received_total")
//				.help("Total number of KAfka events recieved").register();
		
		kafkaEventsCounter = Counter.builder("kafka_events_received_total").description("kafa_test").register(meterRegistry);
	}

	@KafkaListener(topics = "Metric", groupId = "metrics-consumer-group")
	public void listen(String eventData) {
		System.out.println("Received event: " + eventData);
		kafkaEventsCounter.increment();
	}
}

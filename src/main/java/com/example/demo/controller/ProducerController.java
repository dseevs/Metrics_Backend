package com.example.demo.controller;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
@CrossOrigin("*")
@RestController
@RequestMapping("/producer")
public class ProducerController {

	private static final String TOPIC_NAME = "Metric";
	private static final String BOOTSTRAP_SERVERS = "127.0.0.1:9092";
	private final Producer<String, String> kafkaProducer;

	public ProducerController() {
		Properties props = new Properties();
		props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		this.kafkaProducer = new KafkaProducer<>(props);
	}

	@PostMapping("/event")
	public void sendEventToKafka(@RequestBody String eventData) {
		ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, "userEvent", eventData);
		kafkaProducer.send(record, (metadata, exception) -> {
			if (exception != null) {
				System.err.println("Error sending mesage to kaafka" + exception.getMessage());
			}
			else {
				System.out.println("Mesage sent to kafka, offset: "+ metadata.offset());
			}
		});
	}

}

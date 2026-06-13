package com.codemania.task_consumer_sender;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class TaskConsumerSenderApplication {

	public static void main(String[] args) {
		SpringApplication.run(TaskConsumerSenderApplication.class, args);
	}

}

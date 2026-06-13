package com.codemania.task_consumer_sender.service;

import com.codemania.task_consumer_sender.dto.TaskNotificationDto;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@Slf4j
public class KafkaLoader {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private volatile TaskNotificationDto lastNotificationDto;

    @KafkaListener(topics = "${kafka.topic.name}", groupId = "${kafka.consumer.group-id}")
    public void loadTask(ConsumerRecord<String, String> record) {
        log.debug("load from kafka: offset - {}, and value - {}", record.offset(), record.value());

        TaskNotificationDto dto;
        try {
            dto = objectMapper.readValue(record.value(), TaskNotificationDto.class);
            this.lastNotificationDto = dto;
        } catch (Exception e) {
            log.debug("Ex Mapper - {}", e.getMessage());
            this.lastNotificationDto = null;
        }
    }

    public TaskNotificationDto getLastNotificationDto() {
        log.debug("read method getLastNotificationDto(), lastNotificationDto - {}", lastNotificationDto);
        return lastNotificationDto;
    }
}

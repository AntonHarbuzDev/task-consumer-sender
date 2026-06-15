package com.codemania.task_consumer_sender.service;

import com.codemania.task_consumer_sender.dto.TaskNotificationDto;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;

@Component
@Slf4j
public class KafkaLoader {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private List<TaskNotificationDto> lastNotificationDto = new ArrayList<>();
    private boolean isLoaded = false;

    @KafkaListener(topics = "${kafka.topic.name}", groupId = "${kafka.consumer.group-id}")
    public void loadTask(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        log.debug("load from kafka: offset - {}, and value - {}", record.offset(), record.value());

        TaskNotificationDto dto;
        try {
            if (isLoaded) {
                acknowledgment.acknowledge();
                log.debug("messages committed");
                lastNotificationDto.clear();
                isLoaded = false;
                log.debug("loading new task status changes...");
            }

            dto = objectMapper.readValue(record.value(), TaskNotificationDto.class);
            lastNotificationDto.add(dto);

        } catch (Exception e) {
            log.debug("Ex Mapper - {}", e.getMessage());
            this.lastNotificationDto = null;
        }
    }

    public List<TaskNotificationDto> getLastNotificationDto() {
        log.debug("read method getLastNotificationDto(), lastNotificationDto}");
        isLoaded = true;
        return lastNotificationDto;
    }
}

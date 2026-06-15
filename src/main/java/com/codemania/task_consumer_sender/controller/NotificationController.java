package com.codemania.task_consumer_sender.controller;

import com.codemania.task_consumer_sender.dto.TaskNotificationDto;
import com.codemania.task_consumer_sender.service.KafkaLoader;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/notific")
@RequiredArgsConstructor
@Slf4j
public class NotificationController {

    private final KafkaLoader kafkaLoader;

    @GetMapping
    public List<TaskNotificationDto> readTaskNotification() {
        log.debug("read method readTaskNotification()");
        return kafkaLoader.getLastNotificationDto();

    }
}

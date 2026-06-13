package com.codemania.task_consumer_sender.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class TaskNotificationDto {

    private Long id;
    private String title;
    private String status;
}

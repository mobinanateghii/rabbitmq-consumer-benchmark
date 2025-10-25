package com.example.demo.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class MessageLog {
    private String message;
    private String queueName;
    private long deliveryTag;
    private long receivedTime;
    private long ackTime;
    private boolean success;
}

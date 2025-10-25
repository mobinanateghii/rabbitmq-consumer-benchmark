package com.example.demo.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

@AllArgsConstructor
@NoArgsConstructor
@Data
@Builder
public class QueueContext {
    private AtomicLong messageCount = new AtomicLong();
    private long startTime = 0;
    private Queue<MessageLog> messageLogs = new ConcurrentLinkedQueue<>();
    private String routingKey = "";
}

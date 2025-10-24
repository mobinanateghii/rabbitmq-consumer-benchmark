package com.example.demo.service;

import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@RequiredArgsConstructor
public class RabbitConsumerService {

    private final AtomicLong messageCount = new AtomicLong(0);
    private final long startTime = System.currentTimeMillis();

    @RabbitListener(queues = "${spring.rabbitmq.template.default-receive-queue}")
    public void consume(String message, Channel channel, Message rabbitMessage) throws IOException {
        long deliveryTag = rabbitMessage.getMessageProperties().getDeliveryTag();

        try {
            log.info("Received message #{}: {}", messageCount.incrementAndGet(), message);

            if(messageCount.get() % 1000L == 0) {
                long elapsed = System.currentTimeMillis() - startTime;
                log.warn("Processed {} messages in {} ms ({} msg/s)", messageCount, elapsed, messageCount.get() * 1000.0 / elapsed);
            }

            Thread.sleep(5);

            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            log.error("Error processing message: {}", message, e);

            channel.basicNack(deliveryTag, false, true);
        }
    }
}

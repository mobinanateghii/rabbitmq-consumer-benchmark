package com.example.demo.service;

import com.example.demo.dto.MessageDto;
import com.example.demo.dto.MessageLog;
import com.example.demo.dto.QueueDefinition;
import com.example.demo.dto.RabbitScenario;
import com.example.demo.util.MessageUtils;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@RequiredArgsConstructor
public class RabbitConsumerService {
    private final RabbitScenario rabbitScenario;
    private final AtomicLong messageCount = new AtomicLong();
    private volatile long startTime = 0;
    private final Queue<MessageLog> messageLogs = new ConcurrentLinkedQueue<>();

    @RabbitListener(
            queues = "#{rabbitScenario.queueNames}",
            concurrency = "#{rabbitScenario.concurrency}",
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void consume(MessageDto message, Channel channel, Message rabbitMessage) throws IOException, InterruptedException {
        long deliveryTag = rabbitMessage.getMessageProperties().getDeliveryTag();
        long receivedTime = System.currentTimeMillis();

        if (messageCount.get() == 0) {
            startTime = receivedTime;
            log.info("Benchmark started at {}", MessageUtils.formatTimestamp(startTime));
        }

        long count = messageCount.incrementAndGet();
        boolean success = false;

        if (rabbitScenario.getProcessingDelayMs() > 0) {
            Thread.sleep(rabbitScenario.getProcessingDelayMs());
        }

        if (rabbitScenario.isManualAck()) {
            try {
                channel.basicAck(deliveryTag, false);
                success = true;
            } catch (Exception e) {
                log.error("Error acking message: {}", message, e);
                channel.basicNack(deliveryTag, false, true);
            }
        } else {
            success = true;
        }

        messageLogs.add(MessageLog.builder()
                .message(message.getContent())
                .deliveryTag(deliveryTag)
                .receivedTime(receivedTime)
                .ackTime(System.currentTimeMillis())
                .success(success)
                .build());

        if (count % rabbitScenario.getLogInterval() == 0) {
            log.info("Processed {} messages so far...", count);
        }

        if (message.getTotalStreamCount() > 0 && count == message.getTotalStreamCount()) {
            log.info("All {} messages received!", message.getTotalStreamCount());

            finalized();
        }
    }


    private synchronized void finalized() {
        // Flush overview CSV
        flushOverviewCsv();

        // Flush to detailed per-message CSV
        flushDetailToCsv();

        // Reset context for next use
        resetContext();
    }

    private synchronized void flushOverviewCsv() {
        long duration = System.currentTimeMillis() - startTime;
        long totalMessages = messageCount.get();
        double throughput = totalMessages / (duration / 1000.0);

        long sumLatency = 0;
        long maxLatency = 0;
        long minLatency = Long.MAX_VALUE;
        long successCount = 0;

        for (MessageLog logEntry : messageLogs) {
            long latency = logEntry.getAckTime() - logEntry.getReceivedTime();
            sumLatency += latency;
            maxLatency = Math.max(maxLatency, latency);
            minLatency = Math.min(minLatency, latency);
            if (logEntry.isSuccess())
                successCount++;
        }
        double avgLatency = totalMessages > 0 ? (double) sumLatency / totalMessages : 0;
        double successRate = totalMessages > 0 ? (double) successCount / totalMessages * 100 : 0;

        log.info("Benchmark complete for scenario '{}':", rabbitScenario.getScenarioName());
        log.info(" - Exchange: {}, ExchangeType: {}", rabbitScenario.getExchangeName(), rabbitScenario.getExchangeType());
        rabbitScenario.getQueues().forEach(q ->
                log.info(" - Queue: {}, RoutingKey: {}", q.getName(), q.getRoutingKey()));
        log.info(" - Total messages: {}", totalMessages);
        log.info(" - Duration: {} ms", duration);
        log.info(" - Throughput: {} msg/sec", String.format("%.2f", throughput));
        log.info(" - Avg latency: {} ms, Max latency: {} ms, Min latency: {} ms",
                String.format("%.2f", avgLatency), maxLatency, minLatency);
        log.info(" - Success rate: {}%", String.format("%.2f", successRate));


        String fileName = "benchmark_overview_.csv";
        boolean fileExists = new File(fileName).exists();

        try (FileWriter writer = new FileWriter(fileName, true)) {
            if (!fileExists) {
                writer.write("ScenarioName,ExchangeName,QueueName,RoutingKey,ExchangeType,ManualAck,Concurrency,Prefetch,ProcessingDelayMs,LogInterval,TotalMessages,DurationMs,ThroughputMsgPerSec,AvgLatencyMs,MaxLatencyMs,MinLatencyMs,SuccessRatePercent\n");
            }

            String queueNames = String.join(" | ",
                    rabbitScenario.getQueues().stream().map(QueueDefinition::getName).toList());
            String queueRoutingKey = String.join(" | ",
                    rabbitScenario.getQueues().stream().map(QueueDefinition::getRoutingKey).toList());

            writer.write(String.format(
                    "%s,%s,%s,%s,%s,%b,%d,%d,%d,%d,%d,%d,%.2f,%.2f,%d,%d,%.2f%n",
                    rabbitScenario.getScenarioName(),
                    rabbitScenario.getExchangeName(),
                    queueNames,
                    queueRoutingKey,
                    rabbitScenario.getExchangeType(),
                    rabbitScenario.isManualAck(),
                    rabbitScenario.getConcurrency(),
                    rabbitScenario.getPrefetch(),
                    rabbitScenario.getProcessingDelayMs(),
                    rabbitScenario.getLogInterval(),
                    totalMessages,
                    duration,
                    throughput,
                    avgLatency,
                    maxLatency,
                    minLatency,
                    successRate
            ));

            writer.flush();
            log.info("Saved overview for scenario '{}' to {}", rabbitScenario.getScenarioName(), fileName);
        } catch (IOException e) {
            log.error("Error writing overview CSV: {}", e.getMessage());
        }
    }

    private synchronized void flushDetailToCsv() {
        String fileName = String.format("benchmark_detail_results_%s_%d_.csv", rabbitScenario.getScenarioName(), messageLogs.size());
        boolean fileExists = new File(fileName).exists();

        try (FileWriter writer = new FileWriter(fileName, true)) {
            if (!fileExists) {
                writer.write("DeliveryTag,ReceivedEpoch,ReceivedTime,AckEpoch,AckTime,LatencyMs,Success,Message\n");
            }

            for (MessageLog logEntry : messageLogs) {
                long latency = logEntry.getAckTime() - logEntry.getReceivedTime();

                writer.write(String.format(
                        "%d,%d,%s,%d,%s,%d,%b,%s%n",
                        logEntry.getDeliveryTag(),
                        logEntry.getReceivedTime(),
                        MessageUtils.formatTimestamp(logEntry.getReceivedTime()),
                        logEntry.getAckTime(),
                        MessageUtils.formatTimestamp(logEntry.getAckTime()),
                        latency,
                        logEntry.isSuccess(),
                        MessageUtils.cleanMessage(logEntry.getMessage())
                ));
            }

            writer.flush();
//            messageLogs.clear();
            log.info("Saved batch to {}", fileName);

        } catch (IOException e) {
            log.error("Error writing CSV: {}", e.getMessage());
        }
    }

    private synchronized void resetContext() {
        messageCount.set(0);
        startTime = 0;
        messageLogs.clear();
        log.info("Consumer context reset. Ready for next benchmark run.");
    }
}

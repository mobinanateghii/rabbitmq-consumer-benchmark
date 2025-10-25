package com.example.demo.service;

import com.example.demo.dto.MessageDto;
import com.example.demo.dto.MessageLog;
import com.example.demo.dto.QueueContext;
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
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
@RequiredArgsConstructor
public class RabbitConsumerService {
    private final RabbitScenario rabbitScenario;
    private final Map<String, QueueContext> queueContexts = new ConcurrentHashMap<>();

    @RabbitListener(
            queues = "#{rabbitScenario.queueNames}",
            concurrency = "#{rabbitScenario.concurrency}",
            containerFactory = "rabbitListenerContainerFactory"
    )
    public void consume(MessageDto message, Channel channel, Message rabbitMessage) throws IOException, InterruptedException {
        String queueName = rabbitMessage.getMessageProperties().getConsumerQueue();
        String routingKey = rabbitMessage.getMessageProperties().getReceivedRoutingKey();

        QueueContext context = queueContexts.computeIfAbsent(queueName, k -> {
            QueueContext ctx = new QueueContext();
            ctx.setRoutingKey(routingKey);;
            return ctx;
        });

        long deliveryTag = rabbitMessage.getMessageProperties().getDeliveryTag();
        long receivedTime = System.currentTimeMillis();

        if (context.getMessageCount().get() == 0) {
            context.setStartTime(receivedTime);
            log.info("Benchmark started for queue {} at {}", queueName, MessageUtils.formatTimestamp(receivedTime));
        }

        long count = context.getMessageCount().incrementAndGet();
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

        context.getMessageLogs().add(MessageLog.builder()
                .message(message.getContent())
                .queueName(queueName)
                .deliveryTag(deliveryTag)
                .receivedTime(receivedTime)
                .ackTime(System.currentTimeMillis())
                .success(success)
                .build());

        if (count % rabbitScenario.getLogInterval() == 0) {
            log.info("Processed {} messages so far for queue {}", count, queueName);
        }

        if (message.getTotalStreamCount() > 0 && count == message.getTotalStreamCount()) {
            log.info("All {} messages received for queue {}", message.getTotalStreamCount(), queueName);
            finalized(queueName);
        }
    }

    private synchronized void finalized(String queueName) {
        QueueContext context = queueContexts.get(queueName);
        if (context == null)
            return;

        flushOverviewCsv(queueName, context);

        flushDetailToCsv(queueName, context);

        // Reset context for this queue
        context.getMessageCount().set(0);
        context.setStartTime(0);
        context.getMessageLogs().clear();

        log.info("Consumer context reset for queue {}. Ready for next benchmark run.", queueName);
    }

    private void flushOverviewCsv(String queueName, QueueContext context) {
        long duration = System.currentTimeMillis() - context.getStartTime();
        long totalMessages = context.getMessageCount().get();
        double throughput = totalMessages / (duration / 1000.0);

        long sumLatency = 0;
        long maxLatency = 0;
        long minLatency = Long.MAX_VALUE;
        long successCount = 0;

        for (MessageLog logEntry : context.getMessageLogs()) {
            long latency = logEntry.getAckTime() - logEntry.getReceivedTime();
            sumLatency += latency;
            maxLatency = Math.max(maxLatency, latency);
            minLatency = Math.min(minLatency, latency);
            if (logEntry.isSuccess())
                successCount++;
        }

        double avgLatency = totalMessages > 0 ? (double) sumLatency / totalMessages : 0;
        double successRate = totalMessages > 0 ? (double) successCount / totalMessages * 100 : 0;

        String fileName = "benchmark_overview_" + ".csv";
        boolean fileExists = new File(fileName).exists();

        try (FileWriter writer = new FileWriter(fileName, true)) {
            if (!fileExists) {
                writer.write("ScenarioName,ExchangeName,QueueName,RoutingKey,ExchangeType,ManualAck,Concurrency,Prefetch,ProcessingDelayMs,LogInterval,TotalMessages,DurationMs,ThroughputMsgPerSec,AvgLatencyMs,MaxLatencyMs,MinLatencyMs,SuccessRatePercent\n");
            }

            writer.write(String.format(
                    "%s,%s,%s,%s,%s,%b,%d,%d,%d,%d,%d,%d,%.2f,%.2f,%d,%d,%.2f%n",
                    rabbitScenario.getScenarioName(),
                    rabbitScenario.getExchangeName(),
                    queueName,
                    context.getRoutingKey(),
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
        } catch (IOException e) {
            log.error("Error writing overview CSV for queue {}: {}", queueName, e.getMessage());
        }
    }

    private void flushDetailToCsv(String queueName, QueueContext context) {
        String fileName = String.format("benchmark_detail_results_%s_%s_%d_.csv", rabbitScenario.getScenarioName(), queueName, context.getMessageLogs().size());
        boolean fileExists = new File(fileName).exists();

        try (FileWriter writer = new FileWriter(fileName, true)) {
            if (!fileExists) {
                writer.write("DeliveryTag,QueueName,ReceivedEpoch,ReceivedTime,AckEpoch,AckTime,LatencyMs,Success,Message\n");
            }

            for (MessageLog logEntry : context.getMessageLogs()) {
                long latency = logEntry.getAckTime() - logEntry.getReceivedTime();

                writer.write(String.format(
                        "%d,%s,%d,%s,%d,%s,%d,%b,%s%n",
                        logEntry.getDeliveryTag(),
                        logEntry.getQueueName(),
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
        } catch (IOException e) {
            log.error("Error writing detail CSV for queue {}: {}", queueName, e.getMessage());
        }
    }

}

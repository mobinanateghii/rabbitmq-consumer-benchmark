package com.example.demo.dto;

import lombok.Getter;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Getter
public class RabbitScenario {
    private final String scenarioName;
    private final String exchangeName;
    private final String exchangeType;
    private final boolean manualAck;
    private final int concurrency;
    private final int prefetch;
    private final long processingDelayMs;
    private final int logInterval;
    private final List<QueueDefinition> queues;
    private final String[] queueNames;

    public RabbitScenario(Environment env, String scenario) {
        String prefix = "myapp.rabbitmq.scenarios." + scenario + ".";

        this.scenarioName = scenario;
        this.exchangeName = env.getProperty(prefix + "exchange-name");
        this.exchangeType = env.getProperty(prefix + "exchange-type", "direct");
        this.manualAck = Boolean.parseBoolean(env.getProperty(prefix + "manual-ack", "false"));
        this.concurrency = Integer.parseInt(env.getProperty(prefix + "concurrency", "1"));
        this.prefetch = Integer.parseInt(env.getProperty(prefix + "prefetch", "1"));
        this.processingDelayMs = Long.parseLong(env.getProperty(prefix + "processing-delay-ms", "0"));
        this.logInterval = Integer.parseInt(env.getProperty(prefix + "log-interval", "1000"));

        List<QueueDefinition> tempQueues = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String name = env.getProperty(prefix + "queues[" + i + "].name");
            if (name == null || name.isEmpty())
                break;

            String key = env.getProperty(prefix + "queues[" + i + "].routing-key", "");
            tempQueues.add(new QueueDefinition(name, key));
        }
        this.queues = Collections.unmodifiableList(tempQueues);
        this.queueNames = queues.stream().map(QueueDefinition::getName).toArray(String[]::new);
    }

}

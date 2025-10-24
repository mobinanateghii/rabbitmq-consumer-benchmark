package com.example.demo.dto;

import lombok.Getter;
import org.springframework.core.env.Environment;

@Getter
public class RabbitScenario {
    private final String scenarioName;
    private final String exchangeName;
    private final String queueName;
    private final String routingKey;
    private final String exchangeType;
    private final boolean manualAck;
    private final int concurrency;
    private final int prefetch;
    private final long processingDelayMs;
    private final int logInterval;

    public RabbitScenario(Environment env, String scenario) {
        String prefix = "myapp.rabbitmq.scenarios." + scenario + ".";

        this.scenarioName = scenario;
        this.exchangeName = env.getProperty(prefix + "exchange-name");
        this.queueName = env.getProperty(prefix + "queue-name");
        this.routingKey = env.getProperty(prefix + "routing-key");
        this.exchangeType = env.getProperty(prefix + "exchange-type", "direct");
        this.manualAck = Boolean.parseBoolean(env.getProperty(prefix + "manual-ack", "false"));
        this.concurrency = Integer.parseInt(env.getProperty(prefix + "concurrency", "1"));
        this.prefetch = Integer.parseInt(env.getProperty(prefix + "prefetch", "1"));
        this.processingDelayMs = Long.parseLong(env.getProperty(prefix + "processing-delay-ms", "0"));
        this.logInterval = Integer.parseInt(env.getProperty(prefix + "log-interval", "1000"));
    }
}

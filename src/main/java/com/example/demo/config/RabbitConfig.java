package com.example.demo.config;

import com.example.demo.dto.QueueDefinition;
import com.example.demo.dto.RabbitScenario;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.List;

@Configuration
@RequiredArgsConstructor
public class RabbitConfig {
    private final Environment env;

    // --------- Scenario ----------
    @Bean
    public RabbitScenario rabbitScenario() {
        String active = env.getProperty("myapp.rabbitmq.active-scenario");
        return new RabbitScenario(env, active);
    }

    // --------- RabbitAdmin ----------
    @Bean
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        admin.setAutoStartup(true);
        return admin;
    }

    // --------- Declarables (Queues + Exchange + Bindings) ----------
    @Bean
    public Declarables rabbitDeclarables(RabbitScenario scenario) {
        List<Declarable> declarables = new ArrayList<>();

        // Exchange
        Exchange exchange = switch (scenario.getExchangeType().toLowerCase()) {
            case "fanout" -> new FanoutExchange(scenario.getExchangeName());
            case "topic" -> new TopicExchange(scenario.getExchangeName());
            default -> new DirectExchange(scenario.getExchangeName());
        };
        declarables.add(exchange);

        // Queues + Bindings
        for (QueueDefinition def : scenario.getQueues()) {
            Queue queue = new Queue(def.getName(), true);
            declarables.add(queue);

            Binding binding;
            if (exchange instanceof FanoutExchange) {
                binding = BindingBuilder.bind(queue).to((FanoutExchange) exchange);
            } else if (exchange instanceof TopicExchange) {
                binding = BindingBuilder.bind(queue).to((TopicExchange) exchange).with(def.getRoutingKey());
            } else {
                binding = BindingBuilder.bind(queue).to((DirectExchange) exchange).with(def.getRoutingKey());
            }
            declarables.add(binding);
        }

        return new Declarables(declarables);
    }

    // --------- Listener Factory ----------
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(ConnectionFactory connectionFactory, RabbitScenario scenario) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(new Jackson2JsonMessageConverter());
        factory.setConcurrentConsumers(scenario.getConcurrency());
        factory.setMaxConcurrentConsumers(scenario.getConcurrency());
        factory.setPrefetchCount(scenario.getPrefetch());
        factory.setAcknowledgeMode(scenario.isManualAck() ? AcknowledgeMode.MANUAL : AcknowledgeMode.AUTO);
        return factory;
    }

    // --------- Purge Queue (Optional) ----------
    @Bean
    public ApplicationRunner purgeQueueOnStartup(RabbitAdmin rabbitAdmin, RabbitScenario scenario) {
        return args -> {
            for (String queueName : scenario.getQueueNames()) {
                rabbitAdmin.purgeQueue(queueName, false);
            }
        };
    }
}

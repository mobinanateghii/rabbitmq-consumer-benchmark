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
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;

import java.util.List;

@Configuration
@RequiredArgsConstructor
public class RabbitConfig {
    private final Environment env;

    @Bean
    public RabbitScenario rabbitScenario() {
        String active = env.getProperty("myapp.rabbitmq.active-scenario");
        return new RabbitScenario(env, active);
    }

    @Bean
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        admin.setAutoStartup(true);
        return admin;
    }

    @Bean
    public List<Queue> queues(RabbitAdmin rabbitAdmin, RabbitScenario scenario) {
        return scenario.getQueues().stream()
                .map(def -> {
                    Queue queue = new Queue(def.getName(), true);
                    rabbitAdmin.declareQueue(queue);
                    return queue;
                }).toList();
    }

    @Bean
    public Exchange exchange(RabbitScenario scenario) {
        return switch (scenario.getExchangeType().toLowerCase()) {
            case "fanout" -> new FanoutExchange(scenario.getExchangeName(), true, false);
            case "topic" -> new TopicExchange(scenario.getExchangeName(), true, false);
            default -> new DirectExchange(scenario.getExchangeName(), true, false);
        };
    }

    @Bean
    @Order(1)
    public ApplicationRunner declareBindings(RabbitAdmin rabbitAdmin, List<Queue> queues, RabbitScenario scenario) {
        return args -> {
            Exchange exchange = exchange(scenario);
            for (Queue q : queues) {
                QueueDefinition def = scenario.getQueues().stream()
                        .filter(d -> d.getName().equals(q.getName()))
                        .findFirst()
                        .orElseThrow();

                Binding binding;
                if (exchange instanceof FanoutExchange fanout) {
                    binding = BindingBuilder.bind(q).to(fanout);
                } else if (exchange instanceof TopicExchange topic) {
                    binding = BindingBuilder.bind(q).to(topic).with(def.getRoutingKey());
                } else {
                    binding = BindingBuilder.bind(q).to((DirectExchange) exchange).with(def.getRoutingKey());
                }

                rabbitAdmin.declareBinding(binding);
            }
        };
    }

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

}

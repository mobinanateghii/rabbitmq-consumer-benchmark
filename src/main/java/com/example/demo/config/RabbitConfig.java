package com.example.demo.config;

import com.example.demo.dto.RabbitScenario;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.env.Environment;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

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
    public Queue queue(RabbitScenario scenario) {
        return new Queue(scenario.getQueueName(), true);
    }

    @Bean
    public Exchange exchange(RabbitScenario scenario) {
        return switch (scenario.getExchangeType().toLowerCase()) {
            case "fanout" -> new FanoutExchange(scenario.getExchangeName());
            case "topic" -> new TopicExchange(scenario.getExchangeName());
            default -> new DirectExchange(scenario.getExchangeName());
        };
    }

    @Bean
    public Binding binding(Queue queue, Exchange exchange, RabbitScenario scenario) {
        if (exchange instanceof FanoutExchange) {
            return BindingBuilder.bind(queue).to((FanoutExchange) exchange);
        } else if (exchange instanceof TopicExchange) {
            return BindingBuilder.bind(queue).to((TopicExchange) exchange).with(scenario.getRoutingKey());
        } else {
            return BindingBuilder.bind(queue).to((DirectExchange) exchange).with(scenario.getRoutingKey());
        }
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

    @Bean
    public ApplicationRunner purgeQueueOnStartup(RabbitAdmin rabbitAdmin, RabbitScenario scenario) {
        return args -> {
            String queue = scenario.getQueueName();
            rabbitAdmin.purgeQueue(queue, false);
            System.out.println("Queue purged at startup: " + queue);
        };
    }

    @Bean
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        return new RabbitAdmin(connectionFactory);
    }

}

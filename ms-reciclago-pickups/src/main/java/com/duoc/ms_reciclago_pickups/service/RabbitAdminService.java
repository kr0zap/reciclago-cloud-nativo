package com.duoc.ms_reciclago_pickups.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.stereotype.Service;

@Service
public class RabbitAdminService {

    private static final Logger log = LoggerFactory.getLogger(RabbitAdminService.class);

    private final RabbitAdmin rabbitAdmin;

    public RabbitAdminService(RabbitAdmin rabbitAdmin) {
        this.rabbitAdmin = rabbitAdmin;
    }

    public void createQueue(String queueName) {
        Queue queue = QueueBuilder.durable(queueName).build();
        rabbitAdmin.declareQueue(queue);
        log.info("✓ Cola creada dinámicamente con RabbitAdmin: {}", queueName);
    }

    public boolean deleteQueue(String queueName) {
        boolean deleted = rabbitAdmin.deleteQueue(queueName);
        log.info("✓ Cola eliminada {}: {}", queueName, deleted);
        return deleted;
    }

    public QueueInformation getQueueInfo(String queueName) {
        return rabbitAdmin.getQueueInfo(queueName);
    }

    public void purgeQueue(String queueName) {
        rabbitAdmin.purgeQueue(queueName);
        log.info("✓ Cola purgada: {}", queueName);
    }

    public void createExchange(String exchangeName, String type) {
        Exchange exchange;
        if ("topic".equalsIgnoreCase(type)) {
            exchange = ExchangeBuilder.topicExchange(exchangeName).durable(true).build();
        } else if ("fanout".equalsIgnoreCase(type)) {
            exchange = ExchangeBuilder.fanoutExchange(exchangeName).durable(true).build();
        } else {
            exchange = ExchangeBuilder.directExchange(exchangeName).durable(true).build();
        }
        rabbitAdmin.declareExchange(exchange);
        log.info("✓ Exchange creado dinámicamente con RabbitAdmin: {} (tipo: {})", exchangeName, exchange.getType());
    }

    public boolean deleteExchange(String exchangeName) {
        boolean deleted = rabbitAdmin.deleteExchange(exchangeName);
        log.info("✓ Exchange eliminado {}: {}", exchangeName, deleted);
        return deleted;
    }

    public void createBinding(String queueName, String exchangeName, String routingKey) {
        Binding binding = new Binding(
                queueName,
                Binding.DestinationType.QUEUE,
                exchangeName,
                routingKey != null ? routingKey : "",
                null
        );
        rabbitAdmin.declareBinding(binding);
        log.info("✓ Binding creado: Queue [{}] -> Exchange [{}] con RoutingKey [{}]", queueName, exchangeName, routingKey);
    }

    public void deleteBinding(String queueName, String exchangeName, String routingKey) {
        Binding binding = new Binding(
                queueName,
                Binding.DestinationType.QUEUE,
                exchangeName,
                routingKey != null ? routingKey : "",
                null
        );
        rabbitAdmin.removeBinding(binding);
        log.info("✓ Binding eliminado: Queue [{}] -> Exchange [{}] con RoutingKey [{}]", queueName, exchangeName, routingKey);
    }
}

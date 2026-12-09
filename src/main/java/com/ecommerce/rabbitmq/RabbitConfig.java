package com.ecommerce.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

public class RabbitConfig {

    public static final String HOST = "localhost";
    public static final int PORT = 5672;
    public static final String USERNAME = "guest";
    public static final String PASSWORD = "guest";

    public static final String ORDERS_EXCHANGE = "orders_exchange";

    public static final String INVENTORY_QUEUE = "inventory_queue";
    public static final String ANALYTICS_QUEUE = "analytics_queue";

    public static final String INVENTORY_BINDING_KEY = "order.created.*";
    public static final String ANALYTICS_BINDING_KEY = "order.created.electronics";

    public static final String DLX_EXCHANGE = "orders_dlx";
    public static final String DLX_QUEUE = "dead_letter_queue";
    public static final String DLX_ROUTING_KEY = "order.dead";

    public static Connection createConnection() throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        return factory.newConnection();
    }

    // Declare exchanges, queues, and bindings so any service can start first
    public static void setupTopology(Channel channel) throws IOException {
        // Topic exchange allows wildcard and exact routing key matching
        channel.exchangeDeclare(ORDERS_EXCHANGE, BuiltinExchangeType.TOPIC, true);

        // Dead letter exchange and queue to capture rejected invalid orders
        channel.exchangeDeclare(DLX_EXCHANGE, BuiltinExchangeType.DIRECT, true);
        channel.queueDeclare(DLX_QUEUE, true, false, false, null);
        channel.queueBind(DLX_QUEUE, DLX_EXCHANGE, DLX_ROUTING_KEY);

        // Attach DLX to inventory queue so rejected messages (requeue=false) go to dead_letter_queue
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", DLX_EXCHANGE);
        args.put("x-dead-letter-routing-key", DLX_ROUTING_KEY);
        channel.queueDeclare(INVENTORY_QUEUE, true, false, false, args);
        // Wildcard binding: receives all order categories (e.g. electronics, clothing)
        channel.queueBind(INVENTORY_QUEUE, ORDERS_EXCHANGE, INVENTORY_BINDING_KEY);

        // Exact binding: receives only electronics orders
        channel.queueDeclare(ANALYTICS_QUEUE, true, false, false, null);
        channel.queueBind(ANALYTICS_QUEUE, ORDERS_EXCHANGE, ANALYTICS_BINDING_KEY);
    }
}

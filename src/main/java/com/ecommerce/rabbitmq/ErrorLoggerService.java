package com.ecommerce.rabbitmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

public class ErrorLoggerService {

    private static final ObjectMapper mapper = new ObjectMapper();
    // Tracks logged order IDs in memory to avoid logging duplicates
    private static final Set<String> processedOrders = new HashSet<>();

    public static void main(String[] args) throws Exception {
        Connection connection = RabbitConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitConfig.setupTopology(channel);
        // Fair dispatch: process one dead-letter message at a time
        channel.basicQos(1);

        System.out.println("Error Logger Service waiting for dead letter messages...");

        DeliverCallback callback = (consumerTag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);

            try {
                Order order = mapper.readValue(json, Order.class);
                String orderId = delivery.getProperties().getMessageId();
                if (orderId == null) {
                    orderId = order.getOrderId();
                }

                // Idempotency check
                if (processedOrders.contains(orderId)) {
                    channel.basicAck(deliveryTag, false);
                    return;
                }

                System.out.println("Error Logger: Invalid order " + orderId + " routed to DLX");

                processedOrders.add(orderId);
                // Manually acknowledge dead-letter message after logging
                channel.basicAck(deliveryTag, false);
            } catch (Exception e) {
                System.out.println("Error Logger: Failed to parse message - " + e.getMessage());
                channel.basicAck(deliveryTag, false);
            }
        };

        // autoAck = false enables manual acknowledgments
        channel.basicConsume(RabbitConfig.DLX_QUEUE, false, callback, consumerTag -> {});
    }
}

package com.ecommerce.rabbitmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

public class AnalyticsService {

    private static final ObjectMapper mapper = new ObjectMapper();
    // Tracks processed order IDs in memory for idempotency
    private static final Set<String> processedOrders = new HashSet<>();

    public static void main(String[] args) throws Exception {
        Connection connection = RabbitConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitConfig.setupTopology(channel);
        // Fair dispatch: fetch one message at a time until acknowledged
        channel.basicQos(1);

        System.out.println("Analytics Service waiting for electronics orders...");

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
                    System.out.println("Analytics Service: Duplicate order " + orderId + " ignored");
                    channel.basicAck(deliveryTag, false);
                    return;
                }

                System.out.println("Analytics Service: Recording high-value electronics sale for order " + orderId);

                processedOrders.add(orderId);
                // Manually acknowledge after recording analytics
                channel.basicAck(deliveryTag, false);
            } catch (Exception e) {
                System.out.println("Analytics Service: Failed to process message - " + e.getMessage());
                channel.basicReject(deliveryTag, false);
            }
        };

        // autoAck = false enables manual acknowledgments
        channel.basicConsume(RabbitConfig.ANALYTICS_QUEUE, false, callback, consumerTag -> {});
    }
}

package com.ecommerce.rabbitmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

public class InventoryService {

    private static final ObjectMapper mapper = new ObjectMapper();
    // Stores already processed order IDs in memory to avoid duplicate processing
    private static final Set<String> processedOrders = new HashSet<>();

    public static void main(String[] args) throws Exception {
        Connection connection = RabbitConfig.createConnection();
        Channel channel = connection.createChannel();

        RabbitConfig.setupTopology(channel);
        // Fair dispatch: process only 1 unacknowledged message at a time
        channel.basicQos(1);

        System.out.println("Inventory Service waiting for orders...");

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
                    System.out.println("Inventory Service: Duplicate order " + orderId + " ignored");
                    channel.basicAck(deliveryTag, false);
                    return;
                }

                // Reject invalid quantity with requeue=false so RabbitMQ sends it to the DLX
                if (order.getQuantity() < 0) {
                    System.out.println("Inventory Service: Invalid quantity for order " + orderId + ", rejecting to DLX");
                    channel.basicReject(deliveryTag, false);
                    return;
                }

                System.out.println("Inventory Service: Reserved " + order.getQuantity()
                        + " " + order.getCategory() + " item(s) for order " + orderId);

                processedOrders.add(orderId);
                // Manually acknowledge only after processing succeeds
                channel.basicAck(deliveryTag, false);
            } catch (Exception e) {
                System.out.println("Inventory Service: Failed to process message - " + e.getMessage());
                channel.basicReject(deliveryTag, false);
            }
        };

        // autoAck = false enables manual acknowledgments
        channel.basicConsume(RabbitConfig.INVENTORY_QUEUE, false, callback, consumerTag -> {});
    }
}

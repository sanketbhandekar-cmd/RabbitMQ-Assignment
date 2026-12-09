package com.ecommerce.rabbitmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

public class OrderService {

    private static final int PORT = 8080;
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        // Keep a single shared RabbitMQ connection for the service
        Connection connection = RabbitConfig.createConnection();

        try (Channel channel = connection.createChannel()) {
            RabbitConfig.setupTopology(channel);
        }

        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.createContext("/api/orders", exchange -> handleOrder(exchange, connection));
        server.createContext("/", OrderService::serveHomePage);
        server.start();

        System.out.println("Order Service running on http://localhost:" + PORT);
    }

    private static void handleOrder(HttpExchange exchange, Connection connection) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "Only POST method is allowed"));
            return;
        }

        try {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Order order = mapper.readValue(body, Order.class);

            if (order.getCategory() == null || order.getCategory().isBlank()) {
                sendJson(exchange, 400, Map.of("error", "Category is required"));
                return;
            }

            String category = order.getCategory().trim().toLowerCase();
            order.setCategory(category);

            if (order.getOrderId() == null || order.getOrderId().isBlank()) {
                order.setOrderId("ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase());
            }
            order.setEvent("order_placed");

            String routingKey = "order.created." + category;
            byte[] messageBytes = mapper.writeValueAsBytes(order);

            // Include unique order_id in message properties and mark message as persistent (deliveryMode = 2)
            Map<String, Object> headers = new HashMap<>();
            headers.put("order_id", order.getOrderId());

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .contentType("application/json")
                    .deliveryMode(2)
                    .messageId(order.getOrderId())
                    .headers(headers)
                    .build();

            // Open a separate channel per request because channels are not thread-safe
            try (Channel channel = connection.createChannel()) {
                channel.basicPublish(RabbitConfig.ORDERS_EXCHANGE, routingKey, props, messageBytes);
            }

            System.out.println("Published order " + order.getOrderId() + " with routing key: " + routingKey);

            // Return 202 Accepted right away without waiting for background consumers
            Map<String, Object> response = new HashMap<>();
            response.put("message", "Order placed successfully");
            response.put("order_id", order.getOrderId());
            response.put("routing_key", routingKey);
            sendJson(exchange, 202, response);
        } catch (Exception e) {
            sendJson(exchange, 500, Map.of("error", e.getMessage()));
        }
    }

    private static void serveHomePage(HttpExchange exchange) throws IOException {
        if (!"/".equals(exchange.getRequestURI().getPath())) {
            sendJson(exchange, 404, Map.of("error", "Not found"));
            return;
        }

        try (InputStream is = OrderService.class.getResourceAsStream("/index.html")) {
            if (is == null) {
                sendJson(exchange, 404, Map.of("error", "index.html not found"));
                return;
            }
            byte[] html = is.readAllBytes();
            exchange.getResponseHeaders().add("Content-Type", "text/html; charset=UTF-8");
            exchange.sendResponseHeaders(200, html.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(html);
            }
        }
    }

    private static void sendJson(HttpExchange exchange, int statusCode, Object data) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(data);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}

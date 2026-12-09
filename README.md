# E-Commerce Order Processing System (RabbitMQ)

An event-driven order processing system built with Java and RabbitMQ demonstrating a Topic Exchange, manual acknowledgments (`autoAck = false`), fair dispatch (`prefetch_count = 1`), idempotency and a Dead Letter Exchange (DLX).

## Prerequisites

- Docker
- Java 21
- Apache Maven

## 1. Start RabbitMQ

Run RabbitMQ with the Management UI using Docker:

```bash
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

- **AMQP Port:** `5672`
- **Management UI:** http://localhost:15672 (Username: `guest`, Password: `guest`)

## 2. Build & Run the Application Components

Compile the project:

```bash
mvn compile
```

Open 4 separate terminals in the project root and run each service:

1. **Order Service (Publisher API + UI):**
   ```bash
   mvn -q exec:java -Dexec.mainClass="com.ecommerce.rabbitmq.OrderService"
   ```
2. **Inventory Service (Subscriber 1 - `order.created.*`):**
   ```bash
   mvn -q exec:java -Dexec.mainClass="com.ecommerce.rabbitmq.InventoryService"
   ```
3. **Analytics Service (Subscriber 2 - `order.created.electronics`):**
   ```bash
   mvn -q exec:java -Dexec.mainClass="com.ecommerce.rabbitmq.AnalyticsService"
   ```
4. **Error Logger Service (Subscriber 3 - Dead Letter Queue):**
   ```bash
   mvn -q exec:java -Dexec.mainClass="com.ecommerce.rabbitmq.ErrorLoggerService"
   ```

## 3. Trigger the API

### Option A: Using the Web UI
Open http://localhost:8080 in your browser, choose a category (`electronics` or `clothing`), enter a quantity, and click **Submit Order**.

### Option B: Using cURL

- **Electronics order (processed by Inventory & Analytics):**
  ```bash
  curl -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d '{"category":"electronics","quantity":2}'
  ```

- **Clothing order (processed by Inventory only):**
  ```bash
  curl -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d '{"category":"clothing","quantity":1}'
  ```

- **Invalid quantity (rejected by Inventory and routed to DLX):**
  ```bash
  curl -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d '{"category":"clothing","quantity":-1}'
  ```

- **Idempotency check (send the same `order_id` twice):**
  ```bash
  curl -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d '{"order_id":"ORD-DUP-1","category":"electronics","quantity":3}'
  ```

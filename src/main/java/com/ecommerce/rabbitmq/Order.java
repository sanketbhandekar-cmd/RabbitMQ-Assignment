package com.ecommerce.rabbitmq;

import com.fasterxml.jackson.annotation.JsonProperty;

public class Order {

    // Maps JSON field "order_id" to Java field orderId
    @JsonProperty("order_id")
    private String orderId;

    private String category;
    private int quantity;
    private String event;

    // Empty constructor needed by Jackson when reading JSON
    public Order() {
    }

    public Order(String orderId, String category, int quantity, String event) {
        this.orderId = orderId;
        this.category = category;
        this.quantity = quantity;
        this.event = event;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public String getEvent() {
        return event;
    }

    public void setEvent(String event) {
        this.event = event;
    }
}

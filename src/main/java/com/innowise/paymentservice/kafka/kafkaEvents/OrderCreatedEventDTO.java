package com.innowise.paymentservice.kafka.kafkaEvents;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class OrderCreatedEventDTO {
    private Long orderId;
    private Long userId;
    private BigDecimal totalAmount;
}
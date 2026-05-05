package com.innowise.paymentservice.kafka.kafkaEvents;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;


@Data
@AllArgsConstructor
@NoArgsConstructor
public class PaymentEventDTO {
    private String orderId;
    private String userId;
    private PaymentStatus status;

    @JsonIgnore
    public String getStatusAsString() {
        return status != null ? status.name() : null;
    }

    private BigDecimal amount;
}

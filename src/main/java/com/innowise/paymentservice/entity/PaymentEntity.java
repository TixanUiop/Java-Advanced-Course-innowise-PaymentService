package com.innowise.paymentservice.entity;

import com.innowise.paymentservice.entity.enums.PaymentStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Document(collection = "payments")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEntity {

    @Id
    private String id;

    @Field("order_id")
    @Indexed
    private String orderId;

    @Field("user_id")
    @Indexed
    private String userId;

    @Indexed
    private PaymentStatus status;

    @Field("timestamp")
    @Indexed
    private LocalDateTime timestamp;

    @Field("payment_amount")
    private BigDecimal paymentAmount;
}
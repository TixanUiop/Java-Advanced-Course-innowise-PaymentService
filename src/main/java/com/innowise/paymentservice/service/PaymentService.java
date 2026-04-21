package com.innowise.paymentservice.service;

import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public interface PaymentService {

    PaymentEntity createPayment(String orderId, String userId, BigDecimal amount);

    List<PaymentEntity> getPayments(String userId, String orderId, PaymentStatus status);

    BigDecimal getTotalSumForCurrentUser(String userId, LocalDateTime startDate, LocalDateTime endDate);

    BigDecimal getTotalSumForAllUsers(LocalDateTime startDate, LocalDateTime endDate);
}

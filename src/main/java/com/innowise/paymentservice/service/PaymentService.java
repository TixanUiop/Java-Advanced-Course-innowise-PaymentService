package com.innowise.paymentservice.service;

import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Service interface for payment operations.
 */
public interface PaymentService {

    /**
     * Creates a new payment.
     *
     * @param orderId the order ID
     * @param userId the user ID
     * @param amount the payment amount
     * @return created payment entity
     */
    PaymentEntity createPayment(String orderId, String userId, BigDecimal amount);

    /**
     * Retrieves payments by a single filter.
     *
     * @param userId user ID filter
     * @param orderId order ID filter
     * @param status status filter
     * @return list of payments
     */
    List<PaymentEntity> getPayments(String userId, String orderId, PaymentStatus status);

    /**
     * Calculates total sum for a user within date range.
     *
     * @param userId user ID
     * @param startDate start date
     * @param endDate end date
     * @return total sum
     */
    BigDecimal getTotalSumForCurrentUser(String userId, LocalDateTime startDate, LocalDateTime endDate);

    /**
     * Calculates total sum for all users within date range.
     *
     * @param startDate start date
     * @param endDate end date
     * @return total sum
     */
    BigDecimal getTotalSumForAllUsers(LocalDateTime startDate, LocalDateTime endDate);
}
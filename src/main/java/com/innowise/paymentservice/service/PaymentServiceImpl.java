package com.innowise.paymentservice.service;

import com.innowise.paymentservice.client.RandomNumberClient;
import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import com.innowise.paymentservice.exception.KafkaEventSendException;
import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import com.innowise.paymentservice.kafka.producer.PaymentKafkaProducer;
import com.innowise.paymentservice.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Service implementation for payment operations.
 * Handles payment creation, retrieval, and sum calculations.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentServiceImpl implements PaymentService {

    private final PaymentRepository paymentRepository;
    private final RandomNumberClient randomNumberClient;
    private final PaymentKafkaProducer kafkaProducer;

    /**
     * Creates a new payment with random status (SUCCESS/FAILED) based on external API.
     * Sends Kafka event after successful persistence.
     *
     * @param orderId the order ID associated with the payment
     * @param userId the user ID who made the payment
     * @param amount the payment amount
     * @return the created and persisted PaymentEntity
     * @throws KafkaEventSendException if Kafka event delivery fails (transaction rolls back)
     */
    @Override
    public PaymentEntity createPayment(String orderId, String userId, BigDecimal amount) {
        log.info("Creating payment for order: {}, user: {}, amount: {}", orderId, userId, amount);

        int number = randomNumberClient.getRandomNumber();
        PaymentStatus status = (number % 2 == 0)
                ? PaymentStatus.SUCCESS
                : PaymentStatus.FAILED;

        PaymentEntity payment = PaymentEntity.builder()
                .orderId(orderId)
                .userId(userId)
                .status(status)
                .timestamp(LocalDateTime.now())
                .paymentAmount(amount)
                .build();

        PaymentEntity saved = paymentRepository.save(payment);
        log.info("Payment created with id: {}, status: {}", saved.getId(), saved.getStatus());

        PaymentEventDTO event = new PaymentEventDTO(
                saved.getOrderId(),
                saved.getUserId(),
                saved.getStatus(),
                saved.getPaymentAmount()
        );

        try {
            kafkaProducer.sendPaymentEvent(event);
            log.info("Kafka event sent successfully for payment: {}", saved.getId());
            return saved;
        } catch (Exception e) {
            log.error("Failed to send Kafka event for payment: {}, deleting payment", saved.getId(), e);
            paymentRepository.deleteById(saved.getId());
            throw new KafkaEventSendException("Failed to send Kafka event for payment: " + saved.getId(), e);
        }
    }

    /**
     * Retrieves payments by single filter (userId, orderId, or status).
     * Only one filter is allowed at a time.
     *
     * @param userId the user ID filter (optional)
     * @param orderId the order ID filter (optional)
     * @param status the payment status filter (optional)
     * @return list of payments matching the filter
     * @throws IllegalArgumentException if more than one filter is provided
     */
    @Override
    public List<PaymentEntity> getPayments(String userId, String orderId, PaymentStatus status) {
        boolean hasUser = userId != null && !userId.isBlank();
        boolean hasOrder = orderId != null && !orderId.isBlank();
        boolean hasStatus = status != null;

        int filters = (hasUser ? 1 : 0) + (hasOrder ? 1 : 0) + (hasStatus ? 1 : 0);

        if (filters > 1) {
            throw new IllegalArgumentException("Only one filter allowed");
        }

        if (hasUser) {
            return paymentRepository.findByUserId(userId);
        }

        if (hasOrder) {
            return paymentRepository.findByOrderId(orderId);
        }

        if (hasStatus) {
            return paymentRepository.findByStatus(status);
        }

        return paymentRepository.findAll();
    }

    /**
     * Calculates total sum of successful payments for a specific user within a date range.
     *
     * @param userId the user ID
     * @param startDate the start of the date range (inclusive)
     * @param endDate the end of the date range (inclusive)
     * @return total sum of successful payments
     */
    @Override
    public BigDecimal getTotalSumForCurrentUser(String userId, LocalDateTime startDate, LocalDateTime endDate) {
        log.info("Calculating total sum for user: {} between {} and {}", userId, startDate, endDate);

        List<PaymentEntity> payments = paymentRepository.findByUserIdAndTimestampBetween(userId, startDate, endDate);

        BigDecimal total = payments.stream()
                .filter(p -> p.getStatus() == PaymentStatus.SUCCESS)
                .map(PaymentEntity::getPaymentAmount)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        log.info("Total sum for user {}: {}", userId, total);
        return total;
    }

    /**
     * Calculates total sum of successful payments for all users within a date range.
     *
     * @param startDate the start of the date range (inclusive)
     * @param endDate the end of the date range (inclusive)
     * @return total sum of successful payments across all users
     */
    @Override
    public BigDecimal getTotalSumForAllUsers(LocalDateTime startDate, LocalDateTime endDate) {
        log.info("Calculating total sum for all users between {} and {}", startDate, endDate);

        List<PaymentEntity> payments = paymentRepository.findByTimestampBetween(startDate, endDate);

        BigDecimal total = payments.stream()
                .filter(p -> p.getStatus() == PaymentStatus.SUCCESS)
                .map(PaymentEntity::getPaymentAmount)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        log.info("Total sum for all users: {}", total);
        return total;
    }
}
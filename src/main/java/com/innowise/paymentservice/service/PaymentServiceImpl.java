package com.innowise.paymentservice.service;


import com.innowise.paymentservice.client.RandomNumberClient;
import com.innowise.paymentservice.config.RandomApiProperties;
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
import java.util.Random;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentServiceImpl implements PaymentService {

    private final PaymentRepository paymentRepository;

    private final Random random = new Random();

    private final RandomNumberClient randomNumberClient;

    private final PaymentKafkaProducer kafkaProducer;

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
                saved.getStatus().name(),
                saved.getPaymentAmount()
        );
        try {
            kafkaProducer.sendPaymentEvent(event);
            log.info("Kafka event sent successfully for payment: {}", saved.getId());
        } catch (Exception e) {
            log.error("Failed to send Kafka event for payment: {}", saved.getId(), e);
            throw new KafkaEventSendException("Failed to send Kafka event for payment: " + saved.getId(), e);
        }

        return saved;
    }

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

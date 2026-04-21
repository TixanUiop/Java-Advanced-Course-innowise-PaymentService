package com.innowise.paymentservice.repository;


import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface PaymentRepository extends MongoRepository<PaymentEntity, String> {

    List<PaymentEntity> findByUserId(String userId);
    List<PaymentEntity> findByOrderId(String orderId);
    List<PaymentEntity> findByStatus(PaymentStatus status);
    List<PaymentEntity> findByUserIdAndTimestampBetween(String userId, LocalDateTime start, LocalDateTime end);
    List<PaymentEntity> findByTimestampBetween(LocalDateTime start, LocalDateTime end);
}

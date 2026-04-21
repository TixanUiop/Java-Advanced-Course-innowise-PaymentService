package com.innowise.paymentservice.controller;
import com.innowise.paymentservice.dto.PaymentRequestDTO;
import com.innowise.paymentservice.dto.PaymentResponseDTO;
import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import com.innowise.paymentservice.mapper.PaymentMapper;
import com.innowise.paymentservice.service.PaymentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@RestController
@RequestMapping("/api/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    private final PaymentMapper paymentMapper;

    @PostMapping
    public ResponseEntity<PaymentResponseDTO> createPayment(
            @Valid @RequestBody PaymentRequestDTO request) {

        PaymentEntity payment = paymentService.createPayment(
                request.getOrderId(),
                request.getUserId(),
                request.getAmount()
        );

        return ResponseEntity
                .status(201)
                .body(paymentMapper.toDto(payment));
    }

    @GetMapping
    public ResponseEntity<List<PaymentResponseDTO>> getPayments(
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String orderId,
            @RequestParam(required = false) PaymentStatus status) {

        List<PaymentEntity> payments =
                paymentService.getPayments(userId, orderId, status);

        List<PaymentResponseDTO> response = payments.stream()
                .map(paymentMapper::toDto)
                .toList();

        return ResponseEntity.ok(response);
    }

    @GetMapping("/sum/user")
    public ResponseEntity<BigDecimal> getTotalSumForUser(
            @RequestParam String userId,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime startDate,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime endDate) {

        return ResponseEntity.ok(
                paymentService.getTotalSumForCurrentUser(userId, startDate, endDate)
        );
    }


    @GetMapping("/sum/admin")
    public ResponseEntity<BigDecimal> getTotalSumForAdmin(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime startDate,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime endDate) {

        return ResponseEntity.ok(
                paymentService.getTotalSumForAllUsers(startDate, endDate)
        );
    }
}

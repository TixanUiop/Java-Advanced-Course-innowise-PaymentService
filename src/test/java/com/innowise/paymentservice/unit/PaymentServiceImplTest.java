package com.innowise.paymentservice.unit;

import com.innowise.paymentservice.client.RandomNumberClient;
import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import com.innowise.paymentservice.kafka.producer.PaymentKafkaProducer;
import com.innowise.paymentservice.repository.PaymentRepository;
import com.innowise.paymentservice.service.PaymentServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentServiceImplTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private RandomNumberClient randomNumberClient;

    @Mock
    private PaymentKafkaProducer kafkaProducer;

    @InjectMocks
    private PaymentServiceImpl paymentService;

    private PaymentEntity successPayment;
    private PaymentEntity failedPayment;

    @BeforeEach
    void setUp() {
        successPayment = PaymentEntity.builder()
                .id("1")
                .orderId("order-1")
                .userId("user-1")
                .status(PaymentStatus.SUCCESS)
                .timestamp(LocalDateTime.now())
                .paymentAmount(new BigDecimal("100.00"))
                .build();

        failedPayment = PaymentEntity.builder()
                .id("2")
                .orderId("order-2")
                .userId("user-2")
                .status(PaymentStatus.FAILED)
                .timestamp(LocalDateTime.now())
                .paymentAmount(new BigDecimal("50.00"))
                .build();
    }

    @Test
    void createPaymentWithEvenRandomNumberShouldCreateSuccessPayment() {
        String orderId = "order-123";
        String userId = "user-123";
        BigDecimal amount = new BigDecimal("200.00");

        when(randomNumberClient.getRandomNumber()).thenReturn(42);
        when(paymentRepository.save(any(PaymentEntity.class))).thenAnswer(invocation -> {
            PaymentEntity payment = invocation.getArgument(0);
            payment.setId("generated-id");
            return payment;
        });

        PaymentEntity result = paymentService.createPayment(orderId, userId, amount);

        assertThat(result).isNotNull();
        assertThat(result.getId()).isEqualTo("generated-id");
        assertThat(result.getOrderId()).isEqualTo(orderId);
        assertThat(result.getUserId()).isEqualTo(userId);
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.SUCCESS);
        assertThat(result.getPaymentAmount()).isEqualTo(amount);
        assertThat(result.getTimestamp()).isNotNull();

        ArgumentCaptor<PaymentEventDTO> eventCaptor = ArgumentCaptor.forClass(PaymentEventDTO.class);
        verify(kafkaProducer, times(1)).sendPaymentEvent(eventCaptor.capture());

        PaymentEventDTO event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getUserId()).isEqualTo(userId);
        assertThat(event.getStatus()).isEqualTo(PaymentStatus.SUCCESS);  // ← было .isEqualTo("SUCCESS")
        assertThat(event.getAmount()).isEqualTo(amount);
    }

    @Test
    void createPaymentWithOddRandomNumberShouldCreateFailedPayment() {
        when(randomNumberClient.getRandomNumber()).thenReturn(43);
        when(paymentRepository.save(any(PaymentEntity.class))).thenAnswer(invocation -> invocation.getArgument(0));

        PaymentEntity result = paymentService.createPayment("order-1", "user-1", BigDecimal.TEN);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.FAILED);
        verify(kafkaProducer, times(1)).sendPaymentEvent(any());
    }

    @Test
    void getPaymentsWithOnlyUserIdFilterShouldReturnUserPayments() {
        String userId = "user-1";
        when(paymentRepository.findByUserId(userId)).thenReturn(List.of(successPayment));

        List<PaymentEntity> result = paymentService.getPayments(userId, null, null);

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getUserId()).isEqualTo(userId);
        verify(paymentRepository, times(1)).findByUserId(userId);
        verify(paymentRepository, never()).findAll();
    }

    @Test
    void getPaymentsWithOnlyOrderIdFilterShouldReturnOrderPayments() {
        String orderId = "order-1";
        when(paymentRepository.findByOrderId(orderId)).thenReturn(List.of(successPayment, failedPayment));

        List<PaymentEntity> result = paymentService.getPayments(null, orderId, null);

        assertThat(result).hasSize(2);
        assertThat(result.get(0).getOrderId()).isEqualTo(orderId);
        verify(paymentRepository, times(1)).findByOrderId(orderId);
    }

    @Test
    void getPaymentsWithOnlyStatusFilterShouldReturnStatusPayments() {
        PaymentStatus status = PaymentStatus.SUCCESS;
        when(paymentRepository.findByStatus(status)).thenReturn(List.of(successPayment));

        List<PaymentEntity> result = paymentService.getPayments(null, null, status);

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(status);
        verify(paymentRepository, times(1)).findByStatus(status);
    }

    @Test
    void getPaymentsWithNoFiltersShouldReturnAllPayments() {
        List<PaymentEntity> allPayments = Arrays.asList(successPayment, failedPayment);
        when(paymentRepository.findAll()).thenReturn(allPayments);

        List<PaymentEntity> result = paymentService.getPayments(null, null, null);

        assertThat(result).hasSize(2);
        verify(paymentRepository, times(1)).findAll();
    }

    @Test
    void getPaymentsWithMultipleFiltersShouldThrowException() {
        assertThatThrownBy(() -> paymentService.getPayments("user-1", "order-1", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Only one filter allowed");

        assertThatThrownBy(() -> paymentService.getPayments("user-1", null, PaymentStatus.SUCCESS))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> paymentService.getPayments(null, "order-1", PaymentStatus.SUCCESS))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void getTotalSumForCurrentUserWithSuccessPaymentsShouldReturnCorrectSum() {
        String userId = "user-1";
        LocalDateTime startDate = LocalDateTime.now().minusDays(1);
        LocalDateTime endDate = LocalDateTime.now();

        PaymentEntity payment1 = PaymentEntity.builder()
                .userId(userId)
                .status(PaymentStatus.SUCCESS)
                .paymentAmount(new BigDecimal("100.50"))
                .build();
        PaymentEntity payment2 = PaymentEntity.builder()
                .userId(userId)
                .status(PaymentStatus.SUCCESS)
                .paymentAmount(new BigDecimal("200.75"))
                .build();
        PaymentEntity payment3 = PaymentEntity.builder()
                .userId(userId)
                .status(PaymentStatus.FAILED)
                .paymentAmount(new BigDecimal("50.00"))
                .build();

        when(paymentRepository.findByUserIdAndTimestampBetween(eq(userId), any(), any()))
                .thenReturn(Arrays.asList(payment1, payment2, payment3));

        BigDecimal total = paymentService.getTotalSumForCurrentUser(userId, startDate, endDate);

        assertThat(total).isEqualByComparingTo("301.25");
    }

    @Test
    void getTotalSumForCurrentUserWithNoPaymentsShouldReturnZero() {
        when(paymentRepository.findByUserIdAndTimestampBetween(any(), any(), any()))
                .thenReturn(Collections.emptyList());

        BigDecimal total = paymentService.getTotalSumForCurrentUser("user-1", LocalDateTime.now().minusDays(1), LocalDateTime.now());

        assertThat(total).isEqualByComparingTo(BigDecimal.ZERO);
    }

    @Test
    void getTotalSumForAllUsersShouldReturnCorrectSum() {
        LocalDateTime startDate = LocalDateTime.now().minusDays(1);
        LocalDateTime endDate = LocalDateTime.now();

        PaymentEntity payment1 = PaymentEntity.builder()
                .status(PaymentStatus.SUCCESS)
                .paymentAmount(new BigDecimal("150.00"))
                .build();
        PaymentEntity payment2 = PaymentEntity.builder()
                .status(PaymentStatus.SUCCESS)
                .paymentAmount(new BigDecimal("250.00"))
                .build();
        PaymentEntity payment3 = PaymentEntity.builder()
                .status(PaymentStatus.FAILED)
                .paymentAmount(new BigDecimal("100.00"))
                .build();

        when(paymentRepository.findByTimestampBetween(any(), any()))
                .thenReturn(Arrays.asList(payment1, payment2, payment3));

        BigDecimal total = paymentService.getTotalSumForAllUsers(startDate, endDate);

        assertThat(total).isEqualByComparingTo("400.00");
    }
}
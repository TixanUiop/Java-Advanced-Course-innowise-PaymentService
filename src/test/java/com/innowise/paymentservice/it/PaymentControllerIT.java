package com.innowise.paymentservice.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.innowise.paymentservice.dto.PaymentRequestDTO;
import com.innowise.paymentservice.entity.PaymentEntity;
import com.innowise.paymentservice.entity.enums.PaymentStatus;
import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import com.innowise.paymentservice.repository.PaymentRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentControllerIT extends BaseIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private ObjectMapper objectMapper;

    private Consumer<String, PaymentEventDTO> consumer;

    @BeforeEach
    void setUp() {
        paymentRepository.deleteAll();

        String bootstrapServers = getKafkaBootstrapServers();

        JsonDeserializer<PaymentEventDTO> deserializer =
                new JsonDeserializer<>(PaymentEventDTO.class);
        deserializer.addTrustedPackages("*");

        consumer = new DefaultKafkaConsumerFactory<>(
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + System.currentTimeMillis(),
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                ),
                new StringDeserializer(),
                deserializer
        ).createConsumer();

        consumer.subscribe(List.of("payment-events"));

        consumer.poll(Duration.ofMillis(1000));

        consumer.seekToEnd(consumer.assignment());
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void createPaymentShouldReturnCreatedPaymentAndSendKafkaEvent() {
        String orderId = "order-123";

        PaymentRequestDTO request = PaymentRequestDTO.builder()
                .orderId(orderId)
                .userId("user-123")
                .amount(new BigDecimal("99.99"))
                .build();

        ResponseEntity<PaymentEntity> response = restTemplate.postForEntity(
                getBaseUrl() + "/api/payments",
                request,
                PaymentEntity.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        PaymentEntity payment = response.getBody();
        assertThat(payment).isNotNull();
        assertThat(payment.getOrderId()).isEqualTo(orderId);
        assertThat(payment.getUserId()).isEqualTo("user-123");

        assertThat(paymentRepository.findAll()).hasSize(1);

        ConsumerRecords<String, PaymentEventDTO> records =
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));

        assertThat(records.count()).isGreaterThan(0);

        PaymentEventDTO event = null;

        for (var record : records) {
            if (orderId.equals(record.value().getOrderId())) {
                event = record.value();
                break;
            }
        }

        assertThat(event).isNotNull();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getUserId()).isEqualTo("user-123");
        assertThat(event.getAmount()).isEqualByComparingTo("99.99");
    }

    @Test
    void getPaymentsWithUserIdFilterShouldReturnUserPayments() {
        PaymentEntity payment1 = createPaymentEntity("user-1", "order-1", new BigDecimal("100"), PaymentStatus.SUCCESS);
        PaymentEntity payment2 = createPaymentEntity("user-1", "order-2", new BigDecimal("200"), PaymentStatus.FAILED);
        PaymentEntity payment3 = createPaymentEntity("user-2", "order-3", new BigDecimal("150"), PaymentStatus.SUCCESS);

        paymentRepository.saveAll(List.of(payment1, payment2, payment3));

        ResponseEntity<PaymentEntity[]> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments?userId=user-1",
                PaymentEntity[].class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        PaymentEntity[] payments = response.getBody();
        assertThat(payments).hasSize(2);
        assertThat(payments[0].getUserId()).isEqualTo("user-1");
        assertThat(payments[1].getUserId()).isEqualTo("user-1");
    }

    @Test
    void getPaymentsWithOrderIdFilterShouldReturnOrderPayments() {
        PaymentEntity payment1 = createPaymentEntity("user-1", "order-1", new BigDecimal("100"), PaymentStatus.SUCCESS);
        PaymentEntity payment2 = createPaymentEntity("user-2", "order-1", new BigDecimal("200"), PaymentStatus.FAILED);
        PaymentEntity payment3 = createPaymentEntity("user-3", "order-3", new BigDecimal("150"), PaymentStatus.SUCCESS);

        paymentRepository.saveAll(List.of(payment1, payment2, payment3));

        ResponseEntity<PaymentEntity[]> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments?orderId=order-1",
                PaymentEntity[].class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        PaymentEntity[] payments = response.getBody();
        assertThat(payments).hasSize(2);
        assertThat(payments[0].getOrderId()).isEqualTo("order-1");
        assertThat(payments[1].getOrderId()).isEqualTo("order-1");
    }

    @Test
    void getPaymentsWithStatusFilterShouldReturnStatusPayments() {
        PaymentEntity payment1 = createPaymentEntity("user-1", "order-1", new BigDecimal("100"), PaymentStatus.SUCCESS);
        PaymentEntity payment2 = createPaymentEntity("user-2", "order-2", new BigDecimal("200"), PaymentStatus.FAILED);
        PaymentEntity payment3 = createPaymentEntity("user-3", "order-3", new BigDecimal("150"), PaymentStatus.SUCCESS);

        paymentRepository.saveAll(List.of(payment1, payment2, payment3));

        ResponseEntity<PaymentEntity[]> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments?status=SUCCESS",
                PaymentEntity[].class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        PaymentEntity[] payments = response.getBody();
        assertThat(payments).hasSize(2);
        assertThat(payments[0].getStatus()).isEqualTo(PaymentStatus.SUCCESS);
        assertThat(payments[1].getStatus()).isEqualTo(PaymentStatus.SUCCESS);
    }

    @Test
    void getPaymentsWithMultipleFiltersShouldReturnBadRequest() {
        ResponseEntity<String> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments?userId=user-1&orderId=order-1",
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).contains("Only one filter allowed");
    }

    @Test
    void getTotalSumForUserShouldReturnCorrectSum() {
        String userId = "user-test";
        LocalDateTime now = LocalDateTime.now();

        PaymentEntity payment1 = createPaymentEntity(userId, "order-1", new BigDecimal("100.50"), PaymentStatus.SUCCESS);
        PaymentEntity payment2 = createPaymentEntity(userId, "order-2", new BigDecimal("200.25"), PaymentStatus.SUCCESS);
        PaymentEntity payment3 = createPaymentEntity(userId, "order-3", new BigDecimal("50.00"), PaymentStatus.FAILED);

        payment1.setTimestamp(now.minusHours(2));
        payment2.setTimestamp(now.minusHours(1));
        payment3.setTimestamp(now.minusHours(3));

        paymentRepository.saveAll(List.of(payment1, payment2, payment3));

        ResponseEntity<BigDecimal> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments/sum/user?userId=" + userId +
                        "&startDate=" + now.minusDays(1) +
                        "&endDate=" + now,
                BigDecimal.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isEqualByComparingTo("300.75");
    }

    @Test
    void getTotalSumForAdminShouldReturnCorrectSum() {
        LocalDateTime now = LocalDateTime.now();

        PaymentEntity payment1 = createPaymentEntity("user-1", "order-1", new BigDecimal("100.00"), PaymentStatus.SUCCESS);
        PaymentEntity payment2 = createPaymentEntity("user-2", "order-2", new BigDecimal("200.00"), PaymentStatus.SUCCESS);
        PaymentEntity payment3 = createPaymentEntity("user-3", "order-3", new BigDecimal("50.00"), PaymentStatus.FAILED);

        payment1.setTimestamp(now.minusHours(1));
        payment2.setTimestamp(now.minusHours(2));
        payment3.setTimestamp(now.minusHours(3));

        paymentRepository.saveAll(List.of(payment1, payment2, payment3));

        ResponseEntity<BigDecimal> response = restTemplate.getForEntity(
                getBaseUrl() + "/api/payments/sum/admin?startDate=" + now.minusDays(1) + "&endDate=" + now,
                BigDecimal.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isEqualByComparingTo("300.00");
    }

    @Test
    void createPaymentWithInvalidDataShouldReturnBadRequest() {
        PaymentRequestDTO invalidRequest = PaymentRequestDTO.builder()
                .orderId("")
                .userId("")
                .amount(new BigDecimal("-10"))
                .build();

        ResponseEntity<String> response = restTemplate.postForEntity(
                getBaseUrl() + "/api/payments",
                invalidRequest,
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    private PaymentEntity createPaymentEntity(String userId, String orderId, BigDecimal amount, PaymentStatus status) {
        return PaymentEntity.builder()
                .userId(userId)
                .orderId(orderId)
                .paymentAmount(amount)
                .status(status)
                .timestamp(LocalDateTime.now())
                .build();
    }
}
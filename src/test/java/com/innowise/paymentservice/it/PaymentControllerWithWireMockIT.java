package com.innowise.paymentservice.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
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
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;

class PaymentControllerWithWireMockIT extends BaseIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private ObjectMapper objectMapper;

    private WireMockServer wireMockServer;
    private Consumer<String, PaymentEventDTO> consumer;

    @BeforeEach
    void setUp() {
        paymentRepository.deleteAll();

        wireMockServer = new WireMockServer(9561);
        wireMockServer.start();
        configureFor("localhost", 9561);

        String bootstrapServers = getKafkaBootstrapServers();

        JsonDeserializer<PaymentEventDTO> deserializer = new JsonDeserializer<>(PaymentEventDTO.class);
        deserializer.addTrustedPackages("*");

        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, "wiremock-test-group-" + System.currentTimeMillis(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class
        );

        consumer = new DefaultKafkaConsumerFactory<String, PaymentEventDTO>(
                consumerProps,
                new StringDeserializer(),
                deserializer
        ).createConsumer();

        consumer.subscribe(List.of("payment-events"));

        consumer.poll(Duration.ofMillis(3000));
        consumer.seekToBeginning(consumer.assignment());
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void createPaymentWithEvenNumberShouldReturnSuccessAndSendKafkaEvent() throws InterruptedException {
        PaymentRequestDTO request = PaymentRequestDTO.builder()
                .orderId("order-wiremock-1")
                .userId("user-wiremock-1")
                .amount(new BigDecimal("99.99"))
                .build();

        wireMockServer.stubFor(get(urlPathEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withBody("42")));

        ResponseEntity<PaymentEntity> response = restTemplate.postForEntity(
                getBaseUrl() + "/api/payments",
                request,
                PaymentEntity.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        PaymentEntity payment = response.getBody();
        assertThat(payment).isNotNull();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.SUCCESS);
        assertThat(paymentRepository.findAll()).hasSize(1);

        Thread.sleep(2000);

        ConsumerRecords<String, PaymentEventDTO> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        assertThat(records.count()).isGreaterThan(0);
    }

    @Test
    void createPaymentWithOddNumberShouldReturnFailedAndSendKafkaEvent() throws InterruptedException {
        PaymentRequestDTO request = PaymentRequestDTO.builder()
                .orderId("order-wiremock-2")
                .userId("user-wiremock-2")
                .amount(new BigDecimal("50.00"))
                .build();

        wireMockServer.stubFor(get(urlPathEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withBody("43")));

        ResponseEntity<PaymentEntity> response = restTemplate.postForEntity(
                getBaseUrl() + "/api/payments",
                request,
                PaymentEntity.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        PaymentEntity payment = response.getBody();
        assertThat(payment).isNotNull();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(paymentRepository.findAll()).hasSize(1);

        Thread.sleep(2000);

        ConsumerRecords<String, PaymentEventDTO> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        assertThat(records.count()).isGreaterThan(0);
    }

    @Test
    void createPaymentWhenRandomApiFailsShouldUseFallbackAndCreateSuccessPayment() throws InterruptedException {
        PaymentRequestDTO request = PaymentRequestDTO.builder()
                .orderId("order-fallback")
                .userId("user-fallback")
                .amount(new BigDecimal("75.00"))
                .build();

        wireMockServer.stubFor(get(urlPathEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(500)
                        .withBody("Internal Server Error")));

        ResponseEntity<PaymentEntity> response = restTemplate.postForEntity(
                getBaseUrl() + "/api/payments",
                request,
                PaymentEntity.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        PaymentEntity payment = response.getBody();
        assertThat(payment).isNotNull();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.SUCCESS);
        assertThat(paymentRepository.findAll()).hasSize(1);
        Thread.sleep(2000);

        ConsumerRecords<String, PaymentEventDTO> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));
        assertThat(records.count()).isGreaterThan(0);
    }
}
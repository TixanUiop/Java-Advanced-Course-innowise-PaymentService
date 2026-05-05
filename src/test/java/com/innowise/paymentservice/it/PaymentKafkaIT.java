package com.innowise.paymentservice.it;

import com.innowise.paymentservice.entity.enums.PaymentStatus;
import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import com.innowise.paymentservice.kafka.producer.PaymentKafkaProducer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentKafkaIT extends BaseIntegrationTest {

    @Autowired
    private PaymentKafkaProducer kafkaProducer;

    private Consumer<String, PaymentEventDTO> consumer;

    @BeforeEach
    void setUp() {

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

        consumer.poll(Duration.ofSeconds(2));

        consumer.seekToEnd(consumer.assignment());
    }

    @Test
    void shouldSendAndReceivePaymentEvent() {
        String orderId = "order-" + System.currentTimeMillis();

        PaymentEventDTO event = new PaymentEventDTO(
                orderId,
                "user-123",
                PaymentStatus.SUCCESS,
                new BigDecimal("150.75")
        );

        kafkaProducer.sendPaymentEvent(event);

        ConsumerRecords<String, PaymentEventDTO> records =
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));

        assertThat(records).isNotEmpty();

        PaymentEventDTO receivedEvent = null;

        for (var record : records.records("payment-events")) {
            if (orderId.equals(record.value().getOrderId())) {
                receivedEvent = record.value();
                break;
            }
        }

        if (receivedEvent == null) {
            throw new AssertionError("Message not found in Kafka");
        }

        assertThat(receivedEvent.getOrderId()).isEqualTo(orderId);
        assertThat(receivedEvent.getUserId()).isEqualTo("user-123");
        assertThat(receivedEvent.getStatus()).isEqualTo("SUCCESS");
        assertThat(receivedEvent.getAmount()).isEqualByComparingTo("150.75");
    }
}
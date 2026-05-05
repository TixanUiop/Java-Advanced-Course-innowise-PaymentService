package com.innowise.paymentservice.kafka.producer;

import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentKafkaProducer {

    private final KafkaTemplate<String, PaymentEventDTO> kafkaTemplate;

    @Value("${kafka.topic.payment-events:payment-events}")
    private String topic;

    public void sendPaymentEvent(PaymentEventDTO event) {
        log.info("Sending payment event to topic {}: orderId={}, userId={}, status={}",
                topic, event.getOrderId(), event.getUserId(), event.getStatus());

        CompletableFuture<SendResult<String, PaymentEventDTO>> future =
                kafkaTemplate.send(topic, event.getOrderId(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Payment event sent successfully: orderId={}, offset={}, partition={}",
                        event.getOrderId(),
                        result.getRecordMetadata().offset(),
                        result.getRecordMetadata().partition());
            } else {
                log.error("Failed to send payment event: orderId={}", event.getOrderId(), ex);
                throw new RuntimeException("Kafka send failed for orderId: " + event.getOrderId(), ex);
            }
        });
    }
}
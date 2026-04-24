package com.innowise.paymentservice.kafka.producer;


import com.innowise.paymentservice.kafka.kafkaEvents.PaymentEventDTO;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class PaymentKafkaProducer {

    private final KafkaTemplate<String, PaymentEventDTO> kafkaTemplate;

    private static final String TOPIC = "payment-events";

    public void sendPaymentEvent(PaymentEventDTO event) {
        kafkaTemplate.send(TOPIC, event.getOrderId(), event);
    }

}

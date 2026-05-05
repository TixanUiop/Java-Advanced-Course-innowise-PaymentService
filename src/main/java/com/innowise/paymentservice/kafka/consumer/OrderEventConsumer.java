package com.innowise.paymentservice.kafka.consumer;

import com.innowise.paymentservice.kafka.kafkaEvents.OrderCreatedEventDTO;
import com.innowise.paymentservice.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final PaymentService paymentService;

    @KafkaListener(
            topics = "${kafka.topic.order-events:order-events}",
            groupId = "${spring.kafka.consumer.group-id:payment-service-group}"
    )
    public void consumeOrderCreatedEvent(OrderCreatedEventDTO event) {
        log.info("Received order created event: orderId={}, userId={}, amount={}",
                event.getOrderId(), event.getUserId(), event.getTotalAmount());

        paymentService.createPayment(
                String.valueOf(event.getOrderId()),
                String.valueOf(event.getUserId()),
                event.getTotalAmount()
        );
    }
}
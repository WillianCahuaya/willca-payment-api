package com.willca.payment.producer;

import com.willca.payment.event.PaymentCreatedEvent;
import com.willca.payment.event.PaymentNotificationRequestedEvent;
import com.willca.payment.event.PaymentProcessedEvent;
import com.willca.payment.kafka.KafkaTopics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PaymentProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    @Qualifier("transactionalKafkaTemplate")
    private final KafkaTemplate<String, Object> transactionalKafkaTemplate;

    public PaymentProducer(KafkaTemplate<String, Object> kafkaTemplate,
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> transactionalKafkaTemplate) {

        this.kafkaTemplate = kafkaTemplate;
        this.transactionalKafkaTemplate = transactionalKafkaTemplate;
    }

    public void send(PaymentCreatedEvent event) {
        String topic = KafkaTopics.PAYMENT_EVENTS_JSON;
        log.info("Publishing payment event | topic={} | {}", topic, event);
        kafkaTemplate.send(topic, event.paymentId(), event);
        log.info("PRODUCER >>> payment event published");
    }

    public void send(PaymentProcessedEvent event) {
        String topic = KafkaTopics.PAYMENT_PROCESSED_EVENTS_JSON;
        log.info("Publishing payment processed event | topic={} | {}", topic, event);
        transactionalKafkaTemplate.send(topic, event.paymentId(), event);
        log.info("PRODUCER >>> payment processed event published");
    }

    public void send(PaymentNotificationRequestedEvent event) {
        String topic = KafkaTopics.PAYMENT_NOTIFICATION_EVENTS_JSON;
        log.info("Publishing payment notification event | topic={} | {}", topic, event);
        kafkaTemplate.send(topic, event.paymentId(), event);
        log.info("PRODUCER >>> payment notification event published");
    }
}
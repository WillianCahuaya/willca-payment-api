package com.willca.payment.consumer;

import com.willca.payment.event.PaymentNotificationRequestedEvent;
import com.willca.payment.event.PaymentProcessedEvent;
import com.willca.payment.kafka.KafkaGroups;
import com.willca.payment.kafka.KafkaListeners;
import com.willca.payment.kafka.KafkaTopics;
import com.willca.payment.producer.PaymentProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationConsumer {

    private final PaymentProducer paymentProducer;

    @KafkaListener(
            id = KafkaListeners.PAYMENT_NOTIFICATION_LISTENER,
            topics = KafkaTopics.PAYMENT_PROCESSED_EVENTS_JSON,
            groupId = KafkaGroups.PAYMENT_NOTIFICATION_API,
            concurrency = "2"
    )
    public void consume(ConsumerRecord<String, PaymentProcessedEvent> record) {

        PaymentProcessedEvent event = record.value();

        log.info("CONSUMER >>> Payment processed event received | {} | {}", record, event);

        PaymentNotificationRequestedEvent notificationEvent = new PaymentNotificationRequestedEvent(
                        UUID.randomUUID().toString(),
                        event.correlationId(),
                        event.paymentId(),
                        event.userId(),
                        event.amount(),
                        "PAYMENT_PROCESSED"
                );

        paymentProducer.send(notificationEvent);

    }
}
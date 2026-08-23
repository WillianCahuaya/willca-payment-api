package com.willca.payment.consumer;

import com.willca.payment.aop.PerformanceTracker;
import com.willca.payment.event.PaymentNotificationRequestedEvent;
import com.willca.payment.kafka.KafkaGroups;
import com.willca.payment.kafka.KafkaTopics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class EmailNotificationConsumer {

    private final PerformanceTracker performanceTracker;

    @KafkaListener(
            topics = KafkaTopics.PAYMENT_NOTIFICATION_EVENTS_JSON,
            groupId = KafkaGroups.PAYMENT_NOTIFICATION_EMAIL_API,
            concurrency = "2"
    )
    public void consume(ConsumerRecord<String, PaymentNotificationRequestedEvent> record) {
        PaymentNotificationRequestedEvent event = record.value();
        log.info("CONSUMER >>> Email notification event received | {}", event);
        // Send Email
        performanceTracker.emailCompleted(event.correlationId());
    }
}
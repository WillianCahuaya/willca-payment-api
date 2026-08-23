package com.willca.payment.consumer;

import com.willca.payment.event.PaymentCreatedEvent;
import com.willca.payment.event.PaymentProcessedEvent;
import com.willca.payment.kafka.KafkaFactories;
import com.willca.payment.kafka.KafkaGroups;
import com.willca.payment.kafka.KafkaListeners;
import com.willca.payment.kafka.KafkaTopics;
import com.willca.payment.model.ProcessedMessage;
import com.willca.payment.producer.PaymentProducer;
import com.willca.payment.repository.ProcessedMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentProcessingConsumer {

    private final PaymentProducer paymentProducer;
    private final ProcessedMessageRepository processedMessageRepository;

    @KafkaListener(
            id = KafkaListeners.PAYMENT_LISTENER,
            topics = KafkaTopics.PAYMENT_EVENTS_JSON,
            groupId = KafkaGroups.PAYMENT_API,
            concurrency = "3",
            containerFactory = KafkaFactories.MANUEL_CONTAINER_FACTORY
    )
    public void consume(ConsumerRecord<String, PaymentCreatedEvent> record,
                        Acknowledgment acknowledgment) {
        log.info("CONSUMER >>> Payment event received | {}", record);
        PaymentCreatedEvent event = record.value();

        if (processedMessageRepository.existsById(event.eventId())) {
            log.info("IDEMPOTENCY >>> Event already processed | eventId={}", event.eventId());
            acknowledgment.acknowledge();
            return;
        }

        if (event.amount() == null) {
            log.error("Payment amount must be exist");
            return;
        }

        if (event.amount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Payment amount must be greater than zero" );
        }

        BigDecimal fee = event.amount().multiply(new BigDecimal("0.03"));
        BigDecimal total = event.amount().add(fee);

        PaymentProcessedEvent processedEvent =
                new PaymentProcessedEvent(
                        event.correlationId(),
                        UUID.randomUUID().toString(),
                        event.paymentId(),
                        event.userId(),
                        event.amount(),
                        fee,
                        total,
                        "PROCESSED"
                );

        paymentProducer.send(processedEvent);

        processedMessageRepository.save(new ProcessedMessage(event.eventId(), Instant.now()));

        if (event.amount().compareTo(new BigDecimal("9999")) == 0) {
            throw new IllegalArgumentException("Payment amount is invalid");
        }

        acknowledgment.acknowledge();
    }

}
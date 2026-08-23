package com.willca.payment.consumer;

import com.willca.payment.event.PaymentCreatedEvent;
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
public class DtlConsumer {

    @KafkaListener(
            topics = KafkaTopics.PAYMENT_EVENTS_JSON_DLT,
            groupId = KafkaGroups.PAYMENT_DLT_API,
            concurrency = "2"
    )
    public void consumeDlt(ConsumerRecord<String, PaymentCreatedEvent> record) {
        log.info("CONSUMER_DLT >>> event received | key={} | partition={} | offset={} | {}",
                record.key(),
                record.partition(),
                record.offset(),
                record.value());
    }

}

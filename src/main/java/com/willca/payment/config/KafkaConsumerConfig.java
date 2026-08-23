package com.willca.payment.config;

import com.willca.payment.event.PaymentCreatedEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.converter.JacksonJsonMessageConverter;
import org.springframework.kafka.transaction.KafkaTransactionManager;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public JacksonJsonMessageConverter kafkaMessageConverter() {
        return new JacksonJsonMessageConverter();
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentCreatedEvent> manualKafkaListenerContainerFactory(
            ConsumerFactory<String, PaymentCreatedEvent> consumerFactory,
            DefaultErrorHandler errorHandler,
            JacksonJsonMessageConverter kafkaMessageConverter,
            KafkaTransactionManager<String, Object> kafkaTransactionManager) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, PaymentCreatedEvent>();

        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        factory.setRecordMessageConverter(kafkaMessageConverter);

        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.getContainerProperties().setKafkaAwareTransactionManager(kafkaTransactionManager);
        return factory;
    }
}
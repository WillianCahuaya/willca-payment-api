package com.willca.payment.kafka;

public final class KafkaTopics {

    private KafkaTopics() {}

    public static final String PAYMENT_EVENTS_JSON = "payment-events-json";

    public static final String PAYMENT_PROCESSED_EVENTS_JSON = "payment-processed-events-json";

    public static final String PAYMENT_NOTIFICATION_EVENTS_JSON = "payment-notification-events-json";

    public static final String PAYMENT_EVENTS_JSON_DLT = "payment-events-json-dlt";
}

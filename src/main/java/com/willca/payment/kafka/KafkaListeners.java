package com.willca.payment.kafka;

public final class KafkaListeners {

    private KafkaListeners() {}

    public static final String PAYMENT_LISTENER = "payment-listener";
    public static final String PAYMENT_NOTIFICATION_LISTENER = "payment-notification-listener";

    public static final String PAYMENT_DLT_LISTENER = "payment-dlt-listener";
}
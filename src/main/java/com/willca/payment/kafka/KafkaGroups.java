package com.willca.payment.kafka;

public final class KafkaGroups {

    private KafkaGroups() {}

    public static final String PAYMENT_API = "payment-api";
    public static final String PAYMENT_NOTIFICATION_API = "payment-notification-api";
    public static final String PAYMENT_NOTIFICATION_SMS_API = "payment-notification-sms-api";
    public static final String PAYMENT_NOTIFICATION_EMAIL_API = "payment-notification-email-api";
    public static final String PAYMENT_DLT_API = "payment-dlt-api";
}

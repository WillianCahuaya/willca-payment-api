package com.willca.payment.event;

import java.math.BigDecimal;

public record PaymentNotificationRequestedEvent(
        String eventId,
        String correlationId,
        String paymentId,
        Long userId,
        BigDecimal amount,
        String notificationType
) {
}

package com.willca.payment.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentProcessedEvent(
        String correlationId,
        String eventId,
        String paymentId,
        Long userId,
        BigDecimal amount,
        BigDecimal fee,
        BigDecimal total,
        String status
) {
}
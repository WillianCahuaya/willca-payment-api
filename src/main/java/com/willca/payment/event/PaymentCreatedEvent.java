package com.willca.payment.event;

import lombok.ToString;

import java.math.BigDecimal;

public record PaymentCreatedEvent(
        String correlationId,
        String eventId,
        String paymentId,
        Long userId,
        BigDecimal amount
) {
}
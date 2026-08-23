package com.willca.payment.service;

import com.willca.payment.aop.PerformanceTracker;
import com.willca.payment.dto.PaymentRequest;
import com.willca.payment.event.PaymentCreatedEvent;
import com.willca.payment.model.Payment;
import com.willca.payment.producer.PaymentProducer;
import com.willca.payment.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final PerformanceTracker performanceTracker;
    private final PaymentRepository paymentRepository;
    private final PaymentProducer paymentProducer;

    public Payment createPayment(PaymentRequest request, String correlationId) {

        if (correlationId == null) correlationId = UUID.randomUUID().toString();
        performanceTracker.start(correlationId);

        log.info("Creating payment | correlationId={} | {}", correlationId, request);

        Payment payment = new Payment();
        payment.setUserId(request.userId());
        payment.setAmount(request.amount());

        Payment savedPayment = paymentRepository.save(payment);

        log.info("Payment saved | {}", savedPayment);

        PaymentCreatedEvent event = new PaymentCreatedEvent(
                correlationId == null ? UUID.randomUUID().toString(): correlationId,
                UUID.randomUUID().toString(),
                savedPayment.getId(),
                savedPayment.getUserId(),
                savedPayment.getAmount()
        );

        paymentProducer.send(event);

        return savedPayment;
    }
}
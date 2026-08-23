package com.willca.payment.controller;

import com.willca.payment.dto.PaymentRequest;
import com.willca.payment.model.Payment;
import com.willca.payment.service.PaymentService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Payment createPayment(
            @RequestHeader(value = "X-Correlation-ID", required = false) String correlationId,
            @RequestBody PaymentRequest request) {
        return paymentService.createPayment(request, correlationId);
    }

    @PostMapping("/batch")
    public void sendBatch(@RequestBody List<PaymentRequest> requests) {
        //requests.forEach(paymentService::createPayment);
    }

}
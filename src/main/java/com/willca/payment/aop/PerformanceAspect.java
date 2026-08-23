package com.willca.payment.aop;

import com.willca.payment.event.PaymentCreatedEvent;
import com.willca.payment.event.PaymentNotificationRequestedEvent;
import com.willca.payment.event.PaymentProcessedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;

@Aspect
@Component
@Slf4j
public class PerformanceAspect {

    //@Around("execution(* com.willca.payment.consumer..*(..))")
    @Around("@annotation(org.springframework.kafka.annotation.KafkaListener)")
    public Object measurePerformance(ProceedingJoinPoint joinPoint) throws Throwable {

        long receivedAt = System.currentTimeMillis();

        String className = joinPoint.getTarget().getClass().getSimpleName();
        String methodName = joinPoint.getSignature().getName();
        String correlationId = "N/A";
        String eventId = "N/A";

        long eventTimestamp = 0;

        for (Object arg : joinPoint.getArgs()) {

            if (arg instanceof ConsumerRecord<?, ?> record) {

                eventTimestamp = record.timestamp();

                Object value = record.value();

                if (value instanceof PaymentCreatedEvent event) {
                    correlationId = event.correlationId();
                    eventId = event.eventId();
                }

                if (value instanceof PaymentProcessedEvent event) {
                    correlationId = event.correlationId();
                    eventId = event.eventId();
                }

                if (value instanceof PaymentNotificationRequestedEvent event) {
                    correlationId = event.correlationId();
                    eventId = event.eventId();
                }

                break;
            }
        }
        long latency = receivedAt - eventTimestamp;

        try {
            return joinPoint.proceed();
        } finally {
            long processingTime = System.currentTimeMillis() - receivedAt;
            log.info("PERFORMANCE >>> {}.{} | latency={} ms | processingTime={} ms | correlationId={} | eventId={}",
                    className,
                    methodName,
                    latency,
                    processingTime,
                    correlationId,
                    eventId
            );
        }
    }

    @Around("execution(* com.willca.payment.controller..*(..))")
    public Object measureControllerPerformance(ProceedingJoinPoint joinPoint) throws Throwable {

        long start = System.currentTimeMillis();

        String className = joinPoint.getTarget().getClass().getSimpleName();
        String methodName = joinPoint.getSignature().getName();
        try {
            return joinPoint.proceed();
        } finally {
            long processingTime = System.currentTimeMillis() - start;
            log.info("PERFORMANCE >>> CONTROLLER {}.{} | processingTime={} ms",
                    className,
                    methodName,
                    processingTime
            );
        }
    }

    @Around("execution(* com.willca.payment.service..*(..))")
    public Object measureServicePerformance(ProceedingJoinPoint joinPoint) throws Throwable {

        long start = System.currentTimeMillis();
        try {
            return joinPoint.proceed();
        } finally {

            long processingTime = System.currentTimeMillis() - start;

            log.info("PERFORMANCE >>> SERVICE {}.{} | processingTime={} ms",
                    joinPoint.getTarget().getClass().getSimpleName(),
                    joinPoint.getSignature().getName(),
                    processingTime
            );
        }
    }
}



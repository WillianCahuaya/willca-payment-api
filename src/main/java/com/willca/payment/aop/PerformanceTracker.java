package com.willca.payment.aop;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class PerformanceTracker {

    private final Map<String, TraceData> traces = new ConcurrentHashMap<>();

    public void start(String correlationId) {
        traces.put(correlationId, new TraceData(System.currentTimeMillis()));
    }

    public void emailCompleted(String correlationId) {
        TraceData trace = traces.get(correlationId);
        if (trace == null) {
            return;
        }
        trace.emailCompleted = true;
        checkCompleted(correlationId, trace);
    }

    public void smsCompleted(String correlationId) {
        TraceData trace = traces.get(correlationId);
        if (trace == null) {
            return;
        }
        trace.smsCompleted = true;
        checkCompleted(correlationId, trace);
    }

    private void checkCompleted(String correlationId, TraceData trace) {
        if (trace.emailCompleted && trace.smsCompleted) {
            long end = System.currentTimeMillis();
            long e2e = end - trace.startTime;
            log.info("E2E PERFORMANCE >>> correlationId={} | totalTime={} ms", correlationId, e2e);
            traces.remove(correlationId);
        }
    }

    private static class TraceData {
        private final long startTime;
        private boolean emailCompleted;
        private boolean smsCompleted;
        private TraceData(long startTime) {
            this.startTime = startTime;
        }
    }
}

package com.willca.payment.controller;

import com.willca.payment.kafka.KafkaListeners;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {

    private final KafkaListenerEndpointRegistry registry;

    @GetMapping("/listener/container")
    public String showConsumers() {
        var container = registry.getListenerContainer(KafkaListeners.PAYMENT_LISTENER);
        if (container == null) {
            return "Listener container not found";
        }
        return container.toString();
    }

    @GetMapping
    public void listConsumers() {
        registry.getListenerContainers().forEach(container -> {
            log.info(">>> Container: {}", container);
        });
    }

    @PostMapping("/listener/stop/{index}")
    public String stopConsumer2(@PathVariable Integer index) {
        var container = registry.getListenerContainer(KafkaListeners.PAYMENT_LISTENER);
        if (container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
            var containers = concurrent.getContainers();
            log.info("Cantidad de containers: {}", containers.size());
            for (int i = 0; i < containers.size(); i++) {
                log.info("Containers: [{}] => {}", i, containers.get(i));
            }
            containers.get(index).stop();
            return "Consumer detenido num: " + index;
        }
        return "No es un ConcurrentMessageListenerContainer";
    }


}
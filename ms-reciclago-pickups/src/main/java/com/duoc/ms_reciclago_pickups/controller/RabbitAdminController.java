package com.duoc.ms_reciclago_pickups.controller;

import com.duoc.ms_reciclago_pickups.dto.CreateBindingRequest;
import com.duoc.ms_reciclago_pickups.dto.CreateExchangeRequest;
import com.duoc.ms_reciclago_pickups.dto.CreateQueueRequest;
import com.duoc.ms_reciclago_pickups.service.RabbitAdminService;
import jakarta.validation.Valid;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/rabbitmq")
public class RabbitAdminController {

    private final RabbitAdminService adminService;

    public RabbitAdminController(RabbitAdminService adminService) {
        this.adminService = adminService;
    }

    // --- Colas ---
    @PostMapping("/queues")
    public ResponseEntity<?> createQueue(@Valid @RequestBody CreateQueueRequest request) {
        adminService.createQueue(request.getQueueName());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "mensaje", "Cola creada exitosamente",
                "queueName", request.getQueueName()
        ));
    }

    @GetMapping("/queues/{queueName}")
    public ResponseEntity<?> getQueueInfo(@PathVariable String queueName) {
        QueueInformation info = adminService.getQueueInfo(queueName);
        if (info == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", "Cola no encontrada"));
        }
        return ResponseEntity.ok(Map.of(
                "name", info.getName(),
                "messageCount", info.getMessageCount(),
                "consumerCount", info.getConsumerCount()
        ));
    }

    @DeleteMapping("/queues/{queueName}")
    public ResponseEntity<?> deleteQueue(@PathVariable String queueName) {
        boolean deleted = adminService.deleteQueue(queueName);
        return ResponseEntity.ok(Map.of("mensaje", "Cola eliminada", "status", deleted));
    }

    // --- Exchanges ---
    @PostMapping("/exchanges")
    public ResponseEntity<?> createExchange(@Valid @RequestBody CreateExchangeRequest request) {
        adminService.createExchange(request.getExchangeName(), request.getType());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "mensaje", "Exchange creado exitosamente",
                "exchangeName", request.getExchangeName(),
                "type", request.getType() != null ? request.getType() : "direct"
        ));
    }

    @DeleteMapping("/exchanges/{exchangeName}")
    public ResponseEntity<?> deleteExchange(@PathVariable String exchangeName) {
        boolean deleted = adminService.deleteExchange(exchangeName);
        return ResponseEntity.ok(Map.of("mensaje", "Exchange eliminado", "status", deleted));
    }

    // --- Bindings ---
    @PostMapping("/bindings")
    public ResponseEntity<?> createBinding(@Valid @RequestBody CreateBindingRequest request) {
        adminService.createBinding(request.getQueueName(), request.getExchangeName(), request.getRoutingKey());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "mensaje", "Binding creado exitosamente",
                "queueName", request.getQueueName(),
                "exchangeName", request.getExchangeName(),
                "routingKey", request.getRoutingKey() != null ? request.getRoutingKey() : ""
        ));
    }

    @DeleteMapping("/bindings")
    public ResponseEntity<?> deleteBinding(@Valid @RequestBody CreateBindingRequest request) {
        adminService.deleteBinding(request.getQueueName(), request.getExchangeName(), request.getRoutingKey());
        return ResponseEntity.ok(Map.of("mensaje", "Binding eliminado"));
    }
}

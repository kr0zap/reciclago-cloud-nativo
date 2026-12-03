package com.duoc.ms_reciclago_pickups.controller;

import com.duoc.ms_reciclago_pickups.dto.CreateTopicRequest;
import com.duoc.ms_reciclago_pickups.dto.UpdateTopicConfigRequest;
import com.duoc.ms_reciclago_pickups.service.KafkaAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/kafka/admin")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(@Valid @RequestBody CreateTopicRequest request) throws Exception {
        kafkaAdminService.createTopic(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "mensaje", "Tópico Kafka creado exitosamente",
                "topicName", request.getTopicName(),
                "partitions", request.getPartitions(),
                "replicationFactor", request.getReplicationFactor()
        ));
    }

    @GetMapping("/topics")
    public ResponseEntity<?> listTopics() throws Exception {
        return ResponseEntity.ok(Map.of("topics", kafkaAdminService.listTopics()));
    }

    @GetMapping("/topics/{topicName}")
    public ResponseEntity<?> describeTopic(@PathVariable String topicName) throws Exception {
        return ResponseEntity.ok(kafkaAdminService.describeTopic(topicName));
    }

    @PutMapping("/topics/{topicName}/config")
    public ResponseEntity<?> updateTopicConfig(
            @PathVariable String topicName,
            @Valid @RequestBody UpdateTopicConfigRequest request) throws Exception {
        kafkaAdminService.updateTopicConfig(topicName, request);
        return ResponseEntity.ok(Map.of(
                "mensaje", "Configuración de tópico actualizada",
                "topicName", topicName
        ));
    }

    @DeleteMapping("/topics/{topicName}")
    public ResponseEntity<?> deleteTopic(@PathVariable String topicName) throws Exception {
        kafkaAdminService.deleteTopic(topicName);
        return ResponseEntity.ok(Map.of(
                "mensaje", "Tópico Kafka eliminado",
                "topicName", topicName
        ));
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listConsumerGroups() throws Exception {
        return ResponseEntity.ok(Map.of("consumerGroups", kafkaAdminService.listConsumerGroups()));
    }

    @GetMapping("/consumer-groups/{groupId}")
    public ResponseEntity<?> describeConsumerGroup(@PathVariable String groupId) throws Exception {
        return ResponseEntity.ok(kafkaAdminService.describeConsumerGroup(groupId));
    }
}

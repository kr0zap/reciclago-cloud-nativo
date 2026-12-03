package com.duoc.ms_reciclago_pickups.service;

import com.duoc.ms_reciclago_pickups.dto.CreateTopicRequest;
import com.duoc.ms_reciclago_pickups.dto.UpdateTopicConfigRequest;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    private final AdminClient adminClient;

    public KafkaAdminService(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    public void createTopic(CreateTopicRequest request) throws ExecutionException, InterruptedException {
        Map<String, String> configs = new HashMap<>();
        configs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(request.getRetentionMs()));
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, request.getCleanupPolicy());

        NewTopic newTopic = new NewTopic(request.getTopicName(), request.getPartitions(), request.getReplicationFactor())
                .configs(configs);

        adminClient.createTopics(Collections.singletonList(newTopic)).all().get();
        log.info("✓ Tópico Kafka creado dinámicamente: {} (particiones={}, RF={})",
                request.getTopicName(), request.getPartitions(), request.getReplicationFactor());
    }

    public Set<String> listTopics() throws ExecutionException, InterruptedException {
        return adminClient.listTopics().names().get();
    }

    public Map<String, Object> describeTopic(String topicName) throws ExecutionException, InterruptedException {
        TopicDescription desc = adminClient.describeTopics(Collections.singletonList(topicName))
                .allTopicNames().get().get(topicName);

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Config config = adminClient.describeConfigs(Collections.singletonList(resource)).all().get().get(resource);

        Map<String, String> configMap = new LinkedHashMap<>();
        config.entries().stream()
                .filter(e -> e.name().equals(TopicConfig.RETENTION_MS_CONFIG)
                        || e.name().equals(TopicConfig.CLEANUP_POLICY_CONFIG)
                        || e.name().equals(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG))
                .forEach(e -> configMap.put(e.name(), e.value()));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", desc.name());
        result.put("internal", desc.isInternal());
        result.put("partitionsCount", desc.partitions().size());
        result.put("configs", configMap);
        return result;
    }

    public void updateTopicConfig(String topicName, UpdateTopicConfigRequest request)
            throws ExecutionException, InterruptedException {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        List<AlterConfigOp> ops = new ArrayList<>();

        if (request.getRetentionMs() != null) {
            ops.add(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(request.getRetentionMs())),
                    AlterConfigOp.OpType.SET));
        }
        if (request.getCleanupPolicy() != null && !request.getCleanupPolicy().isBlank()) {
            ops.add(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, request.getCleanupPolicy()),
                    AlterConfigOp.OpType.SET));
        }

        if (!ops.isEmpty()) {
            adminClient.incrementalAlterConfigs(Collections.singletonMap(resource, ops)).all().get();
            log.info("✓ Configuración actualizada para tópico Kafka: {}", topicName);
        }
    }

    public void deleteTopic(String topicName) throws ExecutionException, InterruptedException {
        adminClient.deleteTopics(Collections.singletonList(topicName)).all().get();
        log.info("✓ Tópico Kafka eliminado: {}", topicName);
    }

    public List<String> listConsumerGroups() throws ExecutionException, InterruptedException {
        return adminClient.listConsumerGroups().all().get().stream()
                .map(ConsumerGroupListing::groupId)
                .collect(Collectors.toList());
    }

    public Map<String, Object> describeConsumerGroup(String groupId) throws ExecutionException, InterruptedException {
        ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singletonList(groupId))
                .all().get().get(groupId);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("groupId", desc.groupId());
        result.put("state", desc.state().toString());
        result.put("membersCount", desc.members().size());
        result.put("coordinator", desc.coordinator() != null ? desc.coordinator().idString() : "N/A");
        return result;
    }
}

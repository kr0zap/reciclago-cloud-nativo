package com.duoc.ms_reciclago_pickups.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    public static final String TOPIC_PICKUPS_EVENTS = "pickups.events";
    public static final String TOPIC_AUDIT_TIMELINE = "audit.timeline";
    public static final String TOPIC_PICKUPS_EVENTS_DLT = "pickups.events.DLT";
    public static final String TOPIC_AUDIT_TIMELINE_DLT = "audit.timeline.DLT";

    @Bean
    public NewTopic pickupsEventsTopic() {
        return TopicBuilder.name(TOPIC_PICKUPS_EVENTS)
                .partitions(3)
                .replicas(3)
                .config("min.insync.replicas", "2")
                .config("retention.ms", "604800000") // 7 días de retención
                .build();
    }

    @Bean
    public NewTopic auditTimelineTopic() {
        return TopicBuilder.name(TOPIC_AUDIT_TIMELINE)
                .partitions(3)
                .replicas(3)
                .config("min.insync.replicas", "2")
                .config("retention.ms", "2592000000") // 30 días de retención
                .config("cleanup.policy", "compact,delete")
                .build();
    }

    @Bean
    public NewTopic pickupsEventsDltTopic() {
        return TopicBuilder.name(TOPIC_PICKUPS_EVENTS_DLT)
                .partitions(3)
                .replicas(3)
                .config("retention.ms", "604800000")
                .build();
    }

    @Bean
    public NewTopic auditTimelineDltTopic() {
        return TopicBuilder.name(TOPIC_AUDIT_TIMELINE_DLT)
                .partitions(3)
                .replicas(3)
                .config("retention.ms", "2592000000")
                .build();
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        // 3 reintentos con intervalo de 1 segundo antes de enviar al DLT
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("⚠️ [KAFKA RETRY] Intento {} fallido para tópico {} (offset {}): {}",
                        deliveryAttempt, record.topic(), record.offset(), ex.getMessage()));
        return errorHandler;
    }

    @Bean
    public AdminClient kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}

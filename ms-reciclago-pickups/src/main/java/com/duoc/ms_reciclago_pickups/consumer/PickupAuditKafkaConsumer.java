package com.duoc.ms_reciclago_pickups.consumer;

import com.duoc.ms_reciclago_pickups.config.KafkaConfig;
import com.duoc.ms_reciclago_pickups.dto.PickupStateChangeEventDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class PickupAuditKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(PickupAuditKafkaConsumer.class);

    @KafkaListener(topics = {KafkaConfig.TOPIC_PICKUPS_EVENTS, KafkaConfig.TOPIC_AUDIT_TIMELINE}, groupId = "dimao-audit-group")
    public void consumeStateChangeEvent(
            @Payload PickupStateChangeEventDto event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {

        System.out.println("\n" + "=".repeat(80));
        System.out.printf("⚡ >>> EVENTO KAFKA RECIBIDO [AUDITORÍA DIMAO] <<<%n");
        System.out.printf("Partición : %d%n", partition);
        System.out.printf("Offset    : %d%n", offset);
        System.out.printf("Key       : %s%n", key != null ? key : "(sin key)");
        System.out.printf("Retiro ID : %s | Código: %s%n", event.getPickupId(), event.getCodigoRetiro());
        System.out.printf("Transición: %s ===> %s%n", event.getEstadoAnterior(), event.getEstadoNuevo());
        System.out.printf("Vecino    : %s | Comuna: %s%n", event.getVecinoEmail(), event.getComuna());
        System.out.printf("Residuo   : %s | Peso Est: %s kg | Peso Real: %s kg%n",
                event.getResiduoNombre(), event.getPesoEstimadoKg(), event.getPesoRealKg());
        System.out.printf("Timestamp : %s%n", event.getTimestamp());
        System.out.println("=".repeat(80) + "\n");

        log.info("⚡ [KAFKA EVENT LOG - AUDITORÍA DIMAO]: Partición={} | Offset={} | Key={} | {} -> {} (Retiro: {})",
                partition, offset, key, event.getEstadoAnterior(), event.getEstadoNuevo(), event.getCodigoRetiro());
    }
}

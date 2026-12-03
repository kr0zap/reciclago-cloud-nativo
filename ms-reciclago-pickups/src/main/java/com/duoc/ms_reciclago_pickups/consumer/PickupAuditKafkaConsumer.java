package com.duoc.ms_reciclago_pickups.consumer;

import com.duoc.ms_reciclago_pickups.config.KafkaConfig;
import com.duoc.ms_reciclago_pickups.dto.PickupStateChangeEventDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PickupAuditKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(PickupAuditKafkaConsumer.class);

    @KafkaListener(topics = {KafkaConfig.TOPIC_PICKUPS_EVENTS, KafkaConfig.TOPIC_AUDIT_TIMELINE}, groupId = "dimao-audit-group")
    public void consumeStateChangeEvent(PickupStateChangeEventDto event) {
        try {
            // 1. Validación de Payload (Manejo de mensajes defectuosos)
            if (event == null) {
                log.warn("⚠️ [KAFKA ERROR] Payload nulo recibido en tópico de auditoría. Descartando mensaje.");
                return;
            }
            if (event.getCodigoRetiro() == null || event.getCodigoRetiro().isBlank()) {
                log.warn("⚠️ [KAFKA ERROR] Evento sin código de retiro válido. ID: {}. Descartando mensaje defectuoso.", event.getPickupId());
                return;
            }

            // 2. Procesamiento y Logging de Auditoría Inmutable
            log.info("⚡ [KAFKA EVENT LOG - AUDITORÍA INMUTABLE DIMAO]:");
            log.info("   -> ID: {} | Código: {}", event.getPickupId(), event.getCodigoRetiro());
            log.info("   -> Transición: {} ===> {}", event.getEstadoAnterior(), event.getEstadoNuevo());
            log.info("   -> Vecino: {} | Comuna: {}", event.getVecinoEmail(), event.getComuna());
            log.info("   -> Residuo: {} | Peso Est.: {} kg | Peso Real: {} kg",
                    event.getResiduoNombre(), event.getPesoEstimadoKg(), event.getPesoRealKg());
            log.info("   -> Timestamp: {}", event.getTimestamp());

        } catch (Exception e) {
            // 3. Manejo de excepciones para asegurar que mensajes anómalos no interrumpan el Consumer Group
            log.error("❌ [KAFKA CONSUMER ERROR] Error al procesar evento de auditoría para retiro: {}. Causa: {}",
                    (event != null ? event.getCodigoRetiro() : "desconocido"), e.getMessage(), e);
        }
    }
}

package com.duoc.ms_reciclago_routes.consumer;

import com.duoc.ms_reciclago_routes.dto.PickupStateChangeEventDto;
import com.duoc.ms_reciclago_routes.model.PickupAuditLog;
import com.duoc.ms_reciclago_routes.repository.PickupAuditLogRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PickupEventsConsumer {

    private static final Logger log = LoggerFactory.getLogger(PickupEventsConsumer.class);

    private final PickupAuditLogRepository auditLogRepository;

    public PickupEventsConsumer(PickupAuditLogRepository auditLogRepository) {
        this.auditLogRepository = auditLogRepository;
    }

    @KafkaListener(topics = {"pickups.events", "audit.timeline"}, groupId = "routes-audit-group", concurrency = "3")
    public void handlePickupEvent(PickupStateChangeEventDto event) {
        if (event == null || event.getCodigoRetiro() == null || event.getCodigoRetiro().isBlank()) {
            throw new IllegalArgumentException("Payload inválido o sin codigoRetiro");
        }

        PickupAuditLog auditLog = new PickupAuditLog();
        auditLog.setPickupId(event.getPickupId() != null ? event.getPickupId() : 0L);
        auditLog.setCodigoRetiro(event.getCodigoRetiro());
        auditLog.setEstadoAnterior(event.getEstadoAnterior());
        auditLog.setEstadoNuevo(event.getEstadoNuevo());
        auditLog.setComuna(event.getComuna());
        auditLog.setResiduoNombre(event.getResiduoNombre());
        auditLog.setPesoEstimadoKg(event.getPesoEstimadoKg());
        auditLog.setPesoRealKg(event.getPesoRealKg());
        auditLog.setEventTimestamp(event.getTimestamp());

        auditLogRepository.save(auditLog);
        log.info("✓ [ms-routes] Evento persistido en BD (pickup_audit_logs): {} [{} -> {}]",
                event.getCodigoRetiro(), event.getEstadoAnterior(), event.getEstadoNuevo());
    }
}

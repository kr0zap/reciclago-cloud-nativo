package com.duoc.ms_reciclago_routes.repository;

import com.duoc.ms_reciclago_routes.model.PickupAuditLog;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface PickupAuditLogRepository extends JpaRepository<PickupAuditLog, Long> {
    List<PickupAuditLog> findByCodigoRetiroOrderByProcessedAtDesc(String codigoRetiro);
}

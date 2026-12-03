package com.duoc.ms_reciclago_routes.model;

import jakarta.persistence.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "pickup_audit_logs")
public class PickupAuditLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long pickupId;

    @Column(nullable = false)
    private String codigoRetiro;

    private String estadoAnterior;
    private String estadoNuevo;
    private String comuna;
    private String residuoNombre;
    private Double pesoEstimadoKg;
    private Double pesoRealKg;
    private LocalDateTime eventTimestamp;
    private LocalDateTime processedAt;

    public PickupAuditLog() {
        this.processedAt = LocalDateTime.now();
    }

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getPickupId() { return pickupId; }
    public void setPickupId(Long pickupId) { this.pickupId = pickupId; }
    public String getCodigoRetiro() { return codigoRetiro; }
    public void setCodigoRetiro(String codigoRetiro) { this.codigoRetiro = codigoRetiro; }
    public String getEstadoAnterior() { return estadoAnterior; }
    public void setEstadoAnterior(String estadoAnterior) { this.estadoAnterior = estadoAnterior; }
    public String getEstadoNuevo() { return estadoNuevo; }
    public void setEstadoNuevo(String estadoNuevo) { this.estadoNuevo = estadoNuevo; }
    public String getComuna() { return comuna; }
    public void setComuna(String comuna) { this.comuna = comuna; }
    public String getResiduoNombre() { return residuoNombre; }
    public void setResiduoNombre(String residuoNombre) { this.residuoNombre = residuoNombre; }
    public Double getPesoEstimadoKg() { return pesoEstimadoKg; }
    public void setPesoEstimadoKg(Double pesoEstimadoKg) { this.pesoEstimadoKg = pesoEstimadoKg; }
    public Double getPesoRealKg() { return pesoRealKg; }
    public void setPesoRealKg(Double pesoRealKg) { this.pesoRealKg = pesoRealKg; }
    public LocalDateTime getEventTimestamp() { return eventTimestamp; }
    public void setEventTimestamp(LocalDateTime eventTimestamp) { this.eventTimestamp = eventTimestamp; }
    public LocalDateTime getProcessedAt() { return processedAt; }
    public void setProcessedAt(LocalDateTime processedAt) { this.processedAt = processedAt; }
}

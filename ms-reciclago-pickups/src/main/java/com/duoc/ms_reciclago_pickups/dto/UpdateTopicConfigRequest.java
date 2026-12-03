package com.duoc.ms_reciclago_pickups.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;

public class UpdateTopicConfigRequest {

    @Min(value = 60000, message = "La retención mínima es de 60000 ms (1 minuto)")
    private Long retentionMs;

    @Pattern(regexp = "^(delete|compact|compact,delete)$", message = "cleanupPolicy debe ser delete, compact o compact,delete")
    private String cleanupPolicy;

    public UpdateTopicConfigRequest() {}

    public Long getRetentionMs() { return retentionMs; }
    public void setRetentionMs(Long retentionMs) { this.retentionMs = retentionMs; }
    public String getCleanupPolicy() { return cleanupPolicy; }
    public void setCleanupPolicy(String cleanupPolicy) { this.cleanupPolicy = cleanupPolicy; }
}

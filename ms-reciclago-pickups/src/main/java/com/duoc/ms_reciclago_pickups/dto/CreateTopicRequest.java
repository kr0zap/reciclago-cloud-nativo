package com.duoc.ms_reciclago_pickups.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

public class CreateTopicRequest {

    @NotBlank(message = "El nombre del tópico no puede estar vacío")
    @Pattern(regexp = "^[a-zA-Z0-9._-]+$", message = "El nombre del tópico contiene caracteres inválidos")
    private String topicName;

    @Min(value = 1, message = "El número de particiones debe ser al menos 1")
    @Max(value = 50, message = "El número de particiones no puede superar 50")
    private int partitions = 3;

    @Min(value = 1, message = "El factor de replicación debe ser al menos 1")
    @Max(value = 3, message = "El factor de replicación no puede superar 3")
    private short replicationFactor = 3;

    @Min(value = 60000, message = "La retención mínima es de 60000 ms (1 minuto)")
    private long retentionMs = 604800000L; // 7 días por defecto

    @Pattern(regexp = "^(delete|compact|compact,delete)$", message = "cleanupPolicy debe ser delete, compact o compact,delete")
    private String cleanupPolicy = "delete";

    public CreateTopicRequest() {}

    public String getTopicName() { return topicName; }
    public void setTopicName(String topicName) { this.topicName = topicName; }
    public int getPartitions() { return partitions; }
    public void setPartitions(int partitions) { this.partitions = partitions; }
    public short getReplicationFactor() { return replicationFactor; }
    public void setReplicationFactor(short replicationFactor) { this.replicationFactor = replicationFactor; }
    public long getRetentionMs() { return retentionMs; }
    public void setRetentionMs(long retentionMs) { this.retentionMs = retentionMs; }
    public String getCleanupPolicy() { return cleanupPolicy; }
    public void setCleanupPolicy(String cleanupPolicy) { this.cleanupPolicy = cleanupPolicy; }
}

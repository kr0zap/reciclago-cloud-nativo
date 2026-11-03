package com.duoc.ms_reciclago_pickups.controller;

import com.duoc.ms_reciclago_pickups.config.KafkaConfig;
import com.duoc.ms_reciclago_pickups.dto.PickupStateChangeEventDto;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Controlador de demostración y pruebas para Apache Kafka en ReciclaGo.
 * Replica y extiende lo realizado en el tutorial de particiones, offsets y claves.
 */
@RestController
@RequestMapping("/api/kafka")
@CrossOrigin(origins = "*")
public class KafkaController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    public KafkaController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Envía un mensaje arbitrario (String/JSON) con o sin clave (Key).
     * Si se proporciona Key, Kafka garantiza que irá a la misma partición: hash(key) % num_partitions.
     * Si no se proporciona Key, se balancea entre las particiones disponibles.
     */
    @GetMapping("/send")
    public Map<String, Object> sendMessage(
            @RequestParam String message,
            @RequestParam(required = false) String key,
            @RequestParam(required = false, defaultValue = KafkaConfig.TOPIC_TUTORIAL_PARTICIONES) String topic) {

        if (key != null && !key.trim().isEmpty()) {
            kafkaTemplate.send(topic, key.trim(), message);
        } else {
            kafkaTemplate.send(topic, message);
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "ENVIADO");
        response.put("topic", topic);
        response.put("key", (key != null && !key.trim().isEmpty()) ? key.trim() : "(sin key - round robin)");
        response.put("mensaje", message);
        response.put("explicacion", (key != null && !key.trim().isEmpty())
                ? "Con key definida, Kafka garantiza orden y direccionamiento determinista a una partición específica."
                : "Sin key, Kafka distribuye los mensajes de forma alternada entre las 3 particiones.");
        return response;
    }

    /**
     * Simulación de ciclo de vida de un retiro en ReciclaGo:
     * SOLICITADO -> PROGRAMADO -> EN_RUTA -> RETIRADO -> PESADO.
     * Al usar el código de retiro como KEY, todos los eventos caen en la MISMA partición,
     * garantizando orden secuencial inmutable (FIFO) para la auditoría municipal DIMAO.
     */
    @PostMapping("/simulate-lifecycle")
    public Map<String, Object> simulatePickupLifecycle(
            @RequestParam(defaultValue = "RET-DEMO-001") String codigoRetiro,
            @RequestParam(defaultValue = "Santiago") String comuna,
            @RequestParam(defaultValue = "Vidrio") String residuo,
            @RequestParam(defaultValue = "15.0") Double pesoEstimado,
            @RequestParam(defaultValue = "16.2") Double pesoReal) {

        String[] estados = {"SOLICITADO", "PROGRAMADO", "EN_RUTA", "RETIRADO", "PESADO"};
        String estadoAnterior = "NINGUNO";

        for (String estadoNuevo : estados) {
            PickupStateChangeEventDto event = PickupStateChangeEventDto.builder()
                    .pickupId(999L)
                    .codigoRetiro(codigoRetiro)
                    .estadoAnterior(estadoAnterior)
                    .estadoNuevo(estadoNuevo)
                    .vecinoEmail("vecino.demo@correo.cl")
                    .comuna(comuna)
                    .residuoNombre(residuo)
                    .pesoEstimadoKg(pesoEstimado)
                    .pesoRealKg(estadoNuevo.equals("PESADO") ? pesoReal : null)
                    .timestamp(LocalDateTime.now().toString())
                    .build();

            // Enviamos con la clave (KEY) = codigoRetiro
            kafkaTemplate.send(KafkaConfig.TOPIC_PICKUPS_EVENTS, codigoRetiro, event);
            kafkaTemplate.send(KafkaConfig.TOPIC_AUDIT_TIMELINE, codigoRetiro, event);
            estadoAnterior = estadoNuevo;
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "CICLO_COMPLETADO");
        response.put("codigoRetiroKey", codigoRetiro);
        response.put("eventosEmitidos", estados.length);
        response.put("topics", new String[]{KafkaConfig.TOPIC_PICKUPS_EVENTS, KafkaConfig.TOPIC_AUDIT_TIMELINE});
        response.put("garantiaKafka", "Todos los eventos de " + codigoRetiro + " se enviaron a la MISMA partición.");
        return response;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        Map<String, String> health = new LinkedHashMap<>();
        health.put("status", "UP");
        health.put("servicio", "ReciclaGo Pickups - Kafka Engine");
        health.put("topicsConfigurados", KafkaConfig.TOPIC_PICKUPS_EVENTS + ", "
                + KafkaConfig.TOPIC_AUDIT_TIMELINE + ", "
                + KafkaConfig.TOPIC_TUTORIAL_PARTICIONES);
        health.put("kafkaUi", "http://localhost:8085");
        return health;
    }
}

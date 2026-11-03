package com.duoc.ms_reciclago_pickups.consumer;

import com.duoc.ms_reciclago_pickups.config.KafkaConfig;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class KafkaTutorialConsumer {

    @KafkaListener(topics = KafkaConfig.TOPIC_TUTORIAL_PARTICIONES, groupId = "reciclago-tutorial-group")
    public void listen(
            @Payload Object message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {

        System.out.println("\n" + "=".repeat(80));
        System.out.printf(">>> MENSAJE RECIBIDO (RECICLAGO KAFKA TUTORIAL) <<<%n");
        System.out.printf("Partición : %d%n", partition);
        System.out.printf("Offset    : %d%n", offset);
        System.out.printf("Key       : %s%n", key != null ? key : "(sin key)");
        System.out.printf("Mensaje   : %s%n", message);
        System.out.println("=".repeat(80) + "\n");
    }
}

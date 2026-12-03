package com.duoc.ms_reciclago_pickups.controller;

import com.duoc.ms_reciclago_pickups.dto.CreateBindingRequest;
import com.duoc.ms_reciclago_pickups.dto.CreateExchangeRequest;
import com.duoc.ms_reciclago_pickups.dto.CreateQueueRequest;
import com.duoc.ms_reciclago_pickups.service.RabbitAdminService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(RabbitAdminController.class)
public class RabbitAdminControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private RabbitAdminService rabbitAdminService;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @DisplayName("Debe crear una cola exitosamente con HTTP 201")
    public void testCreateQueueSuccess() throws Exception {
        CreateQueueRequest request = new CreateQueueRequest("cola.test.valida");

        mockMvc.perform(post("/api/rabbitmq/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.queueName").value("cola.test.valida"));
    }

    @Test
    @DisplayName("Debe rechazar la creación de cola con nombre vacío (HTTP 400 Bad Request)")
    public void testCreateQueueEmptyNameValidationError() throws Exception {
        CreateQueueRequest request = new CreateQueueRequest("");

        mockMvc.perform(post("/api/rabbitmq/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Debe eliminar una cola exitosamente")
    public void testDeleteQueueSuccess() throws Exception {
        when(rabbitAdminService.deleteQueue("cola.eliminar")).thenReturn(true);

        mockMvc.perform(delete("/api/rabbitmq/queues/cola.eliminar"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value(true));
    }

    @Test
    @DisplayName("Debe crear un exchange de tipo direct o topic")
    public void testCreateExchangeSuccess() throws Exception {
        CreateExchangeRequest request = new CreateExchangeRequest("reciclago.topic.custom", "topic");

        mockMvc.perform(post("/api/rabbitmq/exchanges")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.exchangeName").value("reciclago.topic.custom"))
                .andExpect(jsonPath("$.type").value("topic"));
    }

    @Test
    @DisplayName("Debe crear un binding entre cola y exchange")
    public void testCreateBindingSuccess() throws Exception {
        CreateBindingRequest request = new CreateBindingRequest("q.cmd.email", "dlx.exchange", "q.cmd.email.dlq");

        mockMvc.perform(post("/api/rabbitmq/bindings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.queueName").value("q.cmd.email"))
                .andExpect(jsonPath("$.exchangeName").value("dlx.exchange"));
    }
}

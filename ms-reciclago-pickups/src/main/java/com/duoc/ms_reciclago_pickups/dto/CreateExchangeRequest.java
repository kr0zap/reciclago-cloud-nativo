package com.duoc.ms_reciclago_pickups.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

public class CreateExchangeRequest {

    @NotBlank(message = "El nombre del exchange no puede estar vacío")
    @Pattern(regexp = "^[a-zA-Z0-9._-]+$", message = "El nombre del exchange contiene caracteres inválidos")
    private String exchangeName;

    @Pattern(regexp = "^(?i)(direct|topic|fanout|headers)?$", message = "El tipo de exchange debe ser direct, topic, fanout o headers")
    private String type = "direct";

    public CreateExchangeRequest() {}

    public CreateExchangeRequest(String exchangeName, String type) {
        this.exchangeName = exchangeName;
        this.type = type != null ? type : "direct";
    }

    public String getExchangeName() {
        return exchangeName;
    }

    public void setExchangeName(String exchangeName) {
        this.exchangeName = exchangeName;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }
}

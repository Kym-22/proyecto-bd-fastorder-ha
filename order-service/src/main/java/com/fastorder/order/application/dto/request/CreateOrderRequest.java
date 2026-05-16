package com.fastorder.order.application.dto.request;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import lombok.Data;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

@Data
public class CreateOrderRequest {

    @NotNull(message = "El ID del cliente es obligatorio")
    private UUID customerId;

    @NotEmpty(message = "El pedido debe tener al menos un plato")
    @Valid
    private List<OrderItemRequest> items;

    private String notes;

    @Data
    public static class OrderItemRequest {

        @NotNull(message = "El ID del plato es obligatorio")
        private UUID menuItemId;

        @NotBlank(message = "El nombre del plato es obligatorio")
        private String menuItemName;

        @Min(value = 1, message = "La cantidad mínima es 1")
        @Max(value = 50, message = "La cantidad máxima por plato es 50")
        private Integer quantity;

        @NotNull
        @DecimalMin(value = "0.01")
        private BigDecimal unitPrice;
    }
}

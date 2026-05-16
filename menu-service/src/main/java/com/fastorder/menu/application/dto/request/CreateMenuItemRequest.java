package com.fastorder.menu.application.dto.request;

import jakarta.validation.constraints.*;
import lombok.Data;

import java.math.BigDecimal;
import java.util.UUID;

@Data
public class CreateMenuItemRequest {

    @NotNull(message = "La categoría es obligatoria")
    private UUID categoryId;

    @NotBlank(message = "El nombre del plato es obligatorio")
    @Size(max = 255)
    private String name;

    private String description;

    @NotNull(message = "El precio es obligatorio")
    @DecimalMin(value = "0.01", message = "El precio debe ser mayor a 0")
    @Digits(integer = 8, fraction = 2)
    private BigDecimal price;

    private String imageUrl;

    @Min(value = 1, message = "El tiempo de preparación mínimo es 1 minuto")
    private Integer prepTimeMin = 15;
}

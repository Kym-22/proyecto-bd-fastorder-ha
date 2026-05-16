package com.fastorder.inventory.application.event;

import lombok.*;

import java.math.BigDecimal;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderItemData {

    private UUID       menuItemId;
    private String     menuItemName;
    private Integer    quantity;
    private BigDecimal unitPrice;
}

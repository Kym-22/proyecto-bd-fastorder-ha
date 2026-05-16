package com.fastorder.kitchen.application.dto.response;

import lombok.Builder;
import lombok.Data;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

@Data
@Builder
public class KitchenTicketResponse {
    private UUID id;
    private UUID orderId;
    private UUID customerId;
    private String status;
    private Integer priority;
    private String notes;
    private List<TicketItemResponse> items;
    private OffsetDateTime createdAt;
    private OffsetDateTime startedAt;
    private OffsetDateTime completedAt;

    @Data
    @Builder
    public static class TicketItemResponse {
        private UUID menuItemId;
        private String menuItemName;
        private Integer quantity;
        private String notes;
    }
}

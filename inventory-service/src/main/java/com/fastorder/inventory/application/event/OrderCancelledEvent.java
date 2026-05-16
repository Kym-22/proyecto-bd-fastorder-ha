package com.fastorder.inventory.application.event;

import lombok.*;

import java.time.OffsetDateTime;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderCancelledEvent {

    private UUID          eventId;
    private UUID          orderId;
    private String        reason;
    private OffsetDateTime occurredAt;
    private String        correlationId;
}

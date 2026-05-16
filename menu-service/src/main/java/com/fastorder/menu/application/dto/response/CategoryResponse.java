package com.fastorder.menu.application.dto.response;

import lombok.Builder;
import lombok.Data;

import java.time.OffsetDateTime;
import java.util.UUID;

@Data
@Builder
public class CategoryResponse {
    private UUID id;
    private String name;
    private String description;
    private Integer sortOrder;
    private Boolean active;
    private OffsetDateTime createdAt;
}

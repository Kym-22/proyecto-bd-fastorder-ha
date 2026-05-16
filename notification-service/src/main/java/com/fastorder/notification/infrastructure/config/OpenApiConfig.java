package com.fastorder.notification.infrastructure.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("FastOrder HA — Notification Service API")
                        .description("Fan-out de eventos de dominio — historial de notificaciones")
                        .version("1.0.0"))
                .servers(List.of(new Server().url("http://localhost:8085").description("Local")));
    }
}

package com.fastorder.gateway.config;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import reactor.core.publisher.Mono;

import java.util.Optional;

@Configuration
@EnableWebFluxSecurity
public class SecurityConfig {

    @Bean
    public KeyResolver ipKeyResolver() {
        return exchange -> Mono.just(
            Optional.ofNullable(exchange.getRequest().getRemoteAddress())
                    .map(addr -> addr.getAddress().getHostAddress())
                    .orElse("unknown")
        );
    }

    @Bean
    public SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .authorizeExchange(exchanges -> exchanges
                        // Rutas públicas
                        .pathMatchers(
                                "/api/v1/menu/**", "/api/v1/categories/**",
                                "/auth/**",
                                "/actuator/**", "/fallback",
                                "/v3/api-docs/**", "/swagger-ui/**", "/webjars/**"
                        ).permitAll()
                        // Inventario → solo ADMIN
                        .pathMatchers("/api/v1/inventory/**").hasAuthority("SCOPE_admin")
                        // Cocina → ADMIN o STAFF
                        .pathMatchers("/api/v1/kitchen/**").hasAnyAuthority("SCOPE_admin", "SCOPE_staff")
                        // Pedidos y notificaciones → cualquier usuario autenticado con scope orders
                        .pathMatchers("/api/v1/orders/**").hasAnyAuthority("SCOPE_orders", "SCOPE_admin")
                        .pathMatchers("/api/v1/notifications/**").authenticated()
                        .anyExchange().authenticated()
                )
                .oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()))
                .build();
    }
}

package com.fastorder.gateway.filter;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Extrae los claims del JWT validado y los reenvía como headers HTTP a los microservicios.
 * Así cada servicio conoce quién hace la petición sin tener que validar el JWT nuevamente.
 *
 * Headers propagados:
 *   X-User-Id    → JWT subject (username)
 *   X-User-Scope → scopes del token (ej. "admin orders")
 *
 * Para rutas públicas (sin JWT) no hay SecurityContext — se pasa el exchange sin modificar.
 */
@Component
public class JwtClaimsForwardFilter implements GlobalFilter, Ordered {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        return ReactiveSecurityContextHolder.getContext()
                .map(ctx -> ctx.getAuthentication())
                .filter(auth -> auth instanceof JwtAuthenticationToken)
                .cast(JwtAuthenticationToken.class)
                .map(auth -> {
                    var jwt = auth.getToken();
                    ServerHttpRequest mutated = exchange.getRequest().mutate()
                            .header("X-User-Id",    jwt.getSubject())
                            .header("X-User-Scope", String.valueOf(jwt.getClaim("scope")))
                            .build();
                    return exchange.mutate().request(mutated).build();
                })
                .defaultIfEmpty(exchange)
                .flatMap(chain::filter);
    }

    @Override
    public int getOrder() {
        return 1;
    }
}

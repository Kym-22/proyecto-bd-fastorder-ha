package com.fastorder.gateway.web;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fastorder.gateway.config.JwtConfig;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

/**
 * Emisor de tokens JWT para demo.
 * En producción esto sería un Authorization Server (Keycloak, Auth0, etc.).
 *
 * Usuarios demo:
 *   admin    / admin123    → scopes: admin staff orders
 *   staff    / staff123    → scopes: staff
 *   customer / customer123 → scopes: orders
 */
@RestController
@RequestMapping("/auth")
@RequiredArgsConstructor
public class AuthController {

    private final JwtEncoder jwtEncoder;
    private final JwtConfig  jwtConfig;

    private static final Map<String, DemoUser> USERS = Map.of(
            "admin",    new DemoUser("admin123",    "admin staff orders"),
            "staff",    new DemoUser("staff123",    "staff"),
            "customer", new DemoUser("customer123", "orders")
    );

    record DemoUser(String password, String scope) {}

    record LoginRequest(String username, String password) {}

    record TokenResponse(
            @JsonProperty("access_token") String accessToken,
            @JsonProperty("token_type")   String tokenType,
            @JsonProperty("expires_in")   long expiresIn,
            String error
    ) {}

    @PostMapping("/token")
    public Mono<ResponseEntity<TokenResponse>> token(@RequestBody LoginRequest request) {
        DemoUser user = USERS.get(request.username());
        if (user == null || !user.password().equals(request.password())) {
            return Mono.just(ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(new TokenResponse(null, null, 0, "Credenciales inválidas")));
        }

        Instant now = Instant.now();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer("fastorder-gateway")
                .subject(request.username())
                .issuedAt(now)
                .expiresAt(now.plusSeconds(jwtConfig.getExpirationSeconds()))
                .claim("scope", user.scope())
                .build();

        String token = jwtEncoder.encode(
                JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(), claims)
        ).getTokenValue();

        return Mono.just(ResponseEntity.ok(
                new TokenResponse(token, "Bearer", jwtConfig.getExpirationSeconds(), null)));
    }
}

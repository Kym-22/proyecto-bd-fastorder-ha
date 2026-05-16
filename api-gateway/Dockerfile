# ─── Stage 1: Build ─────────────────────────────────────────────────────────
FROM maven:3.9.6-eclipse-temurin-21-alpine AS builder
WORKDIR /build

# Copiamos todos los pom.xml primero para aprovechar el cache de capas Docker.
# Si solo cambia código fuente, Maven no re-descarga dependencias.
COPY pom.xml ./pom.xml
COPY api-gateway/pom.xml api-gateway/pom.xml
COPY menu-service/pom.xml menu-service/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY kitchen-service/pom.xml kitchen-service/pom.xml
COPY notification-service/pom.xml notification-service/pom.xml

# Descargamos dependencias (capa cacheable)
RUN mvn -pl api-gateway dependency:resolve -B -q

# Copiamos el código fuente del servicio
COPY api-gateway/src api-gateway/src

# Compilamos y empaquetamos (sin tests — el CI los corre por separado)
RUN mvn -pl api-gateway package -DskipTests -B -q

# ─── Stage 2: Runtime ───────────────────────────────────────────────────────
FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

# Usuario no-root por seguridad
RUN addgroup -S fastorder && adduser -S fastorder -G fastorder

COPY --from=builder --chown=fastorder:fastorder /build/api-gateway/target/app.jar app.jar

USER fastorder

EXPOSE 8080

# JVM tuning para contenedores:
# -XX:+UseContainerSupport    → detecta límites de memoria del contenedor
# -XX:MaxRAMPercentage=75.0   → usa max 75% del RAM asignado
# -Djava.security.egd=...     → evita bloqueos en /dev/random en contenedores Linux
ENTRYPOINT ["java", \
    "-XX:+UseContainerSupport", \
    "-XX:MaxRAMPercentage=75.0", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "-jar", "app.jar"]

FROM maven:3.9.6-eclipse-temurin-21-alpine AS builder
WORKDIR /build

COPY pom.xml ./pom.xml
COPY api-gateway/pom.xml api-gateway/pom.xml
COPY menu-service/pom.xml menu-service/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY kitchen-service/pom.xml kitchen-service/pom.xml
COPY notification-service/pom.xml notification-service/pom.xml

RUN mvn -pl notification-service dependency:resolve -B -q

COPY notification-service/src notification-service/src

RUN mvn -pl notification-service package -DskipTests -B -q

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

RUN addgroup -S fastorder && adduser -S fastorder -G fastorder

COPY --from=builder --chown=fastorder:fastorder /build/notification-service/target/app.jar app.jar

USER fastorder

EXPOSE 8085

ENTRYPOINT ["java", \
    "-XX:+UseContainerSupport", \
    "-XX:MaxRAMPercentage=75.0", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "-jar", "app.jar"]

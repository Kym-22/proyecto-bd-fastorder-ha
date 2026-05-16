# FastOrder HA

Sistema distribuido de pedidos para restaurante orientado a alta disponibilidad y resiliencia.

## Tecnologías utilizadas
- Spring Boot
- PostgreSQL
- Redis
- RabbitMQ
- Docker Compose
- Prometheus
- Grafana

## Microservicios
- api-gateway
- order-service
- inventory-service
- kitchen-service
- notification-service
- menu-service

## Características
- Saga Choreography
- Outbox Pattern
- Idempotencia
- Comunicación asíncrona
- Observabilidad
- Caché con Redis

## Ejecución

```bash
docker compose up -d
```

## Swagger
http://localhost:8082/swagger-ui.html

## Health Check
http://localhost:8082/actuator/health

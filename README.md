# FastOrder HA

FastOrder HA es una solución distribuida para la gestión de pedidos en línea, diseñada bajo una arquitectura de microservicios con el objetivo de garantizar escalabilidad, resiliencia, observabilidad y alta disponibilidad en el procesamiento de operaciones críticas.

## Tecnologías utilizadas

- Spring Boot
- PostgreSQL
- RabbitMQ
- Redis
- Docker Compose
- Prometheus
- Grafana
- K6
- OpenAPI / Swagger

## Microservicios

- API Gateway
- Menu Service
- Order Service
- Inventory Service
- Kitchen Service
- Notification Service

## Arquitectura

La solución implementa una arquitectura basada en microservicios, utilizando un API Gateway como punto único de entrada. La comunicación entre servicios combina mecanismos síncronos mediante APIs REST y mecanismos asíncronos mediante RabbitMQ para el procesamiento de eventos.

## Componentes de infraestructura

- PostgreSQL para persistencia de datos.
- Redis para caché y control de concurrencia.
- RabbitMQ para mensajería asíncrona.
- Docker Compose para orquestación de servicios.
- Prometheus para recolección de métricas.
- Grafana para monitoreo y visualización.

## Funcionalidades principales

- Consulta de menú.
- Creación de pedidos.
- Validación de inventario.
- Procesamiento de pedidos en cocina.
- Generación de notificaciones.
- Monitoreo de servicios y métricas.

## Pruebas realizadas

Durante el desarrollo se realizaron:

- Pruebas funcionales.
- Pruebas de endpoints mediante Postman.
- Pruebas de persistencia en PostgreSQL.
- Pruebas de carga utilizando K6.
- Validación de monitoreo mediante Prometheus y Grafana.

## Ejecución del proyecto

La infraestructura puede iniciarse mediante Docker Compose:

```bash
docker compose up -d
```

Posteriormente los servicios estarán disponibles para pruebas y monitoreo a través de los endpoints configurados.

## Autores

Proyecto desarrollado para el curso de Bases de Datos II.

Universidad Mariano Gálvez de Guatemala.

# FastOrder HA — Levanta solo infraestructura (sin compilar servicios)
# Útil para desarrollo local: lanzas la infra y ejecutas los servicios con 'mvn spring-boot:run'

Write-Host "Iniciando infraestructura FastOrder HA..." -ForegroundColor Cyan

Set-Location "$PSScriptRoot\..\infrastructure"

docker compose -f docker-compose.infra.yml up -d

Write-Host ""
Write-Host "Infraestructura levantada:" -ForegroundColor Green
Write-Host "  PostgreSQL menu:         localhost:5432"
Write-Host "  PostgreSQL order:        localhost:5433"
Write-Host "  PostgreSQL inventory:    localhost:5434"
Write-Host "  PostgreSQL kitchen:      localhost:5435"
Write-Host "  PostgreSQL notification: localhost:5436"
Write-Host "  Redis:                   localhost:6379"
Write-Host "  RabbitMQ:                localhost:5672"
Write-Host "  RabbitMQ Management UI:  http://localhost:15672  (fastorder/rabbitmq_secret_2024)"
Write-Host ""
Write-Host "Para levantar todos los servicios:" -ForegroundColor Yellow
Write-Host "  cd infrastructure"
Write-Host "  docker compose up --build"

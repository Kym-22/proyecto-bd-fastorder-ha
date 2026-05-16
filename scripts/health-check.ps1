# FastOrder HA — Verifica health de todos los servicios

$services = @(
    @{ Name = "api-gateway";         Url = "http://localhost:8080/actuator/health" },
    @{ Name = "menu-service";        Url = "http://localhost:8081/actuator/health" },
    @{ Name = "order-service";       Url = "http://localhost:8082/actuator/health" },
    @{ Name = "inventory-service";   Url = "http://localhost:8083/actuator/health" },
    @{ Name = "kitchen-service";     Url = "http://localhost:8084/actuator/health" },
    @{ Name = "notification-service";Url = "http://localhost:8085/actuator/health" }
)

Write-Host "FastOrder HA — Health Check" -ForegroundColor Cyan
Write-Host ("=" * 50)

foreach ($svc in $services) {
    try {
        $response = Invoke-RestMethod -Uri $svc.Url -TimeoutSec 5
        $status = $response.status
        if ($status -eq "UP") {
            Write-Host "  [OK] $($svc.Name.PadRight(25)) $status" -ForegroundColor Green
        } else {
            Write-Host "  [!!] $($svc.Name.PadRight(25)) $status" -ForegroundColor Yellow
        }
    } catch {
        Write-Host "  [KO] $($svc.Name.PadRight(25)) DOWN / Unreachable" -ForegroundColor Red
    }
}

Write-Host ""
Write-Host "Swagger UIs:"
Write-Host "  menu-service:    http://localhost:8081/swagger-ui.html"
Write-Host "  order-service:   http://localhost:8082/swagger-ui.html"
Write-Host "  inventory:       http://localhost:8083/swagger-ui.html"
Write-Host "  kitchen:         http://localhost:8084/swagger-ui.html"
Write-Host "  RabbitMQ UI:     http://localhost:15672"
Write-Host "  Prometheus:      http://localhost:9090"
Write-Host "  Grafana:         http://localhost:3000  (admin/grafana_admin_2024)"

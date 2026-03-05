#!/usr/bin/env pwsh
# Build all Docker images for Exercise 02

Write-Host "Building Docker images for Exercise 02..." -ForegroundColor Cyan
Write-Host ""

$images = @(
    @{Name="order-producer"; Path="./producer"},
    @{Name="email-consumer"; Path="./consumers/email-service"},
    @{Name="analytics-consumer"; Path="./consumers/analytics-service"},
    @{Name="inventory-consumer"; Path="./consumers/inventory-service"}
)

foreach ($img in $images) {
    Write-Host "Building $($img.Name)..." -ForegroundColor Yellow
    docker build -t "$($img.Name):latest" $img.Path
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✅ $($img.Name) built successfully" -ForegroundColor Green
    } else {
        Write-Host "❌ Failed to build $($img.Name)" -ForegroundColor Red
        exit 1
    }
    Write-Host ""
}

Write-Host "✅ All images built successfully!" -ForegroundColor Green
Write-Host ""
Write-Host "Built images:" -ForegroundColor Cyan
docker images | Select-String -Pattern "order-producer|email-consumer|analytics-consumer|inventory-consumer"

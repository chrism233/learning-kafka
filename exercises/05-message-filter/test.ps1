#!/usr/bin/env pwsh
# Test script for Exercise 05: Message Filter Pattern

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Exercise 05: Message Filter Pattern" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

# Check if kubectl is available
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) {
    Write-Host "❌ kubectl not found. Please install kubectl." -ForegroundColor Red
    exit 1
}

Write-Host "Step 1: Building Docker images..." -ForegroundColor Yellow

# Build producer image
Write-Host "  Building order-producer-filter..." -ForegroundColor Gray
docker build -t order-producer-filter:latest ./producer
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build producer image" -ForegroundColor Red
    exit 1
}

# Build consumer images
Write-Host "  Building high-value-filter..." -ForegroundColor Gray
docker build -t high-value-filter:latest ./consumers/high-value-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build high-value-filter image" -ForegroundColor Red
    exit 1
}

Write-Host "  Building premium-filter..." -ForegroundColor Gray
docker build -t premium-filter:latest ./consumers/premium-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build premium-filter image" -ForegroundColor Red
    exit 1
}

Write-Host "  Building regional-filter..." -ForegroundColor Gray
docker build -t regional-filter:latest ./consumers/regional-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build regional-filter image" -ForegroundColor Red
    exit 1
}

Write-Host "✅ Images built successfully" -ForegroundColor Green
Write-Host ""

Write-Host "Step 2: Deploying to Kubernetes..." -ForegroundColor Yellow

# Create topic
Write-Host "  Creating topic..." -ForegroundColor Gray
kubectl apply -f k8s/01-topic.yaml
Start-Sleep -Seconds 5

# Deploy producer
Write-Host "  Deploying producer..." -ForegroundColor Gray
kubectl apply -f k8s/02-producer.yaml

# Deploy consumers
Write-Host "  Deploying filter consumers..." -ForegroundColor Gray
kubectl apply -f k8s/03-consumers.yaml

Write-Host "✅ Deployments created" -ForegroundColor Green
Write-Host ""

Write-Host "Step 3: Waiting for pods to be ready..." -ForegroundColor Yellow
Write-Host "  (This may take 30-60 seconds)" -ForegroundColor Gray
Write-Host ""

Start-Sleep -Seconds 10

# Wait for producer
Write-Host "  Waiting for producer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/order-producer-filter -n kafka

# Wait for consumers
Write-Host "  Waiting for high-value filter..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/high-value-filter -n kafka

Write-Host "  Waiting for premium filter..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/premium-filter -n kafka

Write-Host "  Waiting for regional filter..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/regional-filter -n kafka

Write-Host "✅ All pods are running" -ForegroundColor Green
Write-Host ""

Write-Host "Step 4: Verifying deployment..." -ForegroundColor Yellow
kubectl get pods -n kafka | Select-String -Pattern "producer-filter|value-filter|premium-filter|regional-filter"
Write-Host ""

Write-Host "Step 5: Checking consumer groups..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

$groups = kubectl exec my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>$null | Select-String -Pattern "high-value|premium|regional"

if ($groups) {
    Write-Host "✅ Consumer groups created:" -ForegroundColor Green
    $groups | ForEach-Object { Write-Host "  - $_" -ForegroundColor Gray }
} else {
    Write-Host "⚠️  Consumer groups not yet visible (may take a moment)" -ForegroundColor Yellow
}
Write-Host ""

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "✅ Exercise 05 Setup Complete!" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

Write-Host "📊 Monitoring Commands:" -ForegroundColor Yellow
Write-Host ""
Write-Host "View producer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/order-producer-filter -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View high-value filter logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/high-value-filter -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View premium filter logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/premium-filter -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View regional filter logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/regional-filter -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View all filter logs in parallel:" -ForegroundColor Gray
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/high-value-filter -n kafka'" -ForegroundColor White
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/premium-filter -n kafka'" -ForegroundColor White
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/regional-filter -n kafka'" -ForegroundColor White
Write-Host ""
Write-Host "Check filter statistics:" -ForegroundColor Gray
Write-Host "  kubectl logs deployment/high-value-filter -n kafka | Select-String 'STATISTICS'" -ForegroundColor White
Write-Host ""
Write-Host "Check consumer group lag:" -ForegroundColor Gray
Write-Host "  kubectl exec my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group high-value-orders-group" -ForegroundColor White
Write-Host ""
Write-Host "Cleanup:" -ForegroundColor Gray
Write-Host "  kubectl delete -f k8s/" -ForegroundColor White
Write-Host ""

Write-Host "🎓 Key Observations:" -ForegroundColor Cyan
Write-Host "   1. Same topic, different filters!" -ForegroundColor Cyan
Write-Host "   2. Each consumer only processes messages matching its criteria" -ForegroundColor Cyan
Write-Host "   3. Watch filter pass rates in statistics" -ForegroundColor Cyan
Write-Host "   4. Notice some orders match multiple filters" -ForegroundColor Cyan
Write-Host ""

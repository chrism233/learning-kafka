#!/usr/bin/env pwsh
# Test script for Exercise 02: Publish-Subscribe Channel

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Exercise 02: Publish-Subscribe Channel" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

# Check if kubectl is available
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) {
    Write-Host "❌ kubectl not found. Please install kubectl." -ForegroundColor Red
    exit 1
}

Write-Host "Step 1: Building Docker images..." -ForegroundColor Yellow

# Build producer image
Write-Host "  Building order-producer..." -ForegroundColor Gray
docker build -t order-producer:latest ./producer
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build producer image" -ForegroundColor Red
    exit 1
}

# Build consumer images
Write-Host "  Building email-consumer..." -ForegroundColor Gray
docker build -t email-consumer:latest ./consumers/email-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build email-consumer image" -ForegroundColor Red
    exit 1
}

Write-Host "  Building analytics-consumer..." -ForegroundColor Gray
docker build -t analytics-consumer:latest ./consumers/analytics-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build analytics-consumer image" -ForegroundColor Red
    exit 1
}

Write-Host "  Building inventory-consumer..." -ForegroundColor Gray
docker build -t inventory-consumer:latest ./consumers/inventory-service
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build inventory-consumer image" -ForegroundColor Red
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
Write-Host "  Deploying consumers..." -ForegroundColor Gray
kubectl apply -f k8s/03-consumers.yaml

Write-Host "✅ Deployments created" -ForegroundColor Green
Write-Host ""

Write-Host "Step 3: Waiting for pods to be ready..." -ForegroundColor Yellow
Write-Host "  (This may take 30-60 seconds)" -ForegroundColor Gray
Write-Host ""

Start-Sleep -Seconds 10

# Wait for producer
Write-Host "  Waiting for producer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/order-producer -n kafka

# Wait for consumers
Write-Host "  Waiting for email consumer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/email-consumer -n kafka

Write-Host "  Waiting for analytics consumer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/analytics-consumer -n kafka

Write-Host "  Waiting for inventory consumer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/inventory-consumer -n kafka

Write-Host "✅ All pods are running" -ForegroundColor Green
Write-Host ""

Write-Host "Step 4: Verifying deployment..." -ForegroundColor Yellow
kubectl get pods -n kafka | Select-String -Pattern "order-producer|email-consumer|analytics-consumer|inventory-consumer"
Write-Host ""

Write-Host "Step 5: Checking consumer groups..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

$groups = kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>$null | Select-String -Pattern "email|analytics|inventory"

if ($groups) {
    Write-Host "✅ Consumer groups created:" -ForegroundColor Green
    $groups | ForEach-Object { Write-Host "  - $_" -ForegroundColor Gray }
} else {
    Write-Host "⚠️  Consumer groups not yet visible (may take a moment)" -ForegroundColor Yellow
}
Write-Host ""

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "✅ Exercise 02 Setup Complete!" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

Write-Host "📊 Monitoring Commands:" -ForegroundColor Yellow
Write-Host ""
Write-Host "View producer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/order-producer -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View email consumer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/email-consumer -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View analytics consumer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/analytics-consumer -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View inventory consumer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/inventory-consumer -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View all consumer logs in parallel:" -ForegroundColor Gray
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/email-consumer -n kafka'" -ForegroundColor White
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/analytics-consumer -n kafka'" -ForegroundColor White
Write-Host "  Start-Process powershell -ArgumentList '-NoExit', '-Command', 'kubectl logs -f deployment/inventory-consumer -n kafka'" -ForegroundColor White
Write-Host ""
Write-Host "Check consumer group status:" -ForegroundColor Gray
Write-Host "  kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group email-service-group" -ForegroundColor White
Write-Host ""
Write-Host "Cleanup:" -ForegroundColor Gray
Write-Host "  kubectl delete -f k8s/" -ForegroundColor White
Write-Host ""

Write-Host "🎓 Observe that ALL THREE consumers receive EVERY message!" -ForegroundColor Cyan
Write-Host "   This is the Publish-Subscribe pattern in action." -ForegroundColor Cyan
Write-Host ""

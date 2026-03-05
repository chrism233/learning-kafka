# Exercise 01: Message Channel Test Script (PowerShell)
# For Windows users

$ErrorActionPreference = "Stop"

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Exercise 01: Message Channel" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Check Kubernetes cluster
Write-Host "Checking Kubernetes cluster..." -ForegroundColor Yellow
try {
    kubectl cluster-info | Out-Null
    Write-Host "✓ Kubernetes cluster is running" -ForegroundColor Green
} catch {
    Write-Host "✗ Kubernetes cluster not running" -ForegroundColor Red
    Write-Host "Start your cluster (minikube start or enable in Docker Desktop)"
    exit 1
}

Write-Host ""

# Check if using minikube
$usingMinikube = $false
try {
    $minikubeStatus = minikube status 2>$null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✓ Using minikube" -ForegroundColor Green
        $usingMinikube = $true
        # Set Docker environment to minikube
        & minikube docker-env | Invoke-Expression
    }
} catch {
    Write-Host "✓ Using Docker Desktop or other Kubernetes" -ForegroundColor Green
}

Write-Host ""
Write-Host "Step 1: Creating namespace..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow
kubectl apply -f k8s/00-namespace.yaml
Write-Host "✓ Namespace created" -ForegroundColor Green
Write-Host ""

Write-Host "Step 2: Building Docker images..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow

# Build producer image
Write-Host "Building producer image..." -ForegroundColor Cyan
docker build -t order-producer:latest producer/
if ($LASTEXITCODE -ne 0) {
    Write-Host "✗ Failed to build producer image" -ForegroundColor Red
    exit 1
}

# Build consumer image
Write-Host "Building consumer image..." -ForegroundColor Cyan
docker build -t order-consumer:latest consumer/
if ($LASTEXITCODE -ne 0) {
    Write-Host "✗ Failed to build consumer image" -ForegroundColor Red
    exit 1
}

Write-Host "✓ Images built successfully" -ForegroundColor Green
Write-Host ""

Write-Host "Step 3: Creating Kafka topic..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow
kubectl apply -f k8s/01-topic.yaml
Write-Host "✓ Topic created" -ForegroundColor Green
Write-Host ""

Write-Host "Waiting for topic to be ready..." -ForegroundColor Cyan
Start-Sleep -Seconds 5
Write-Host ""

Write-Host "Step 4: Deploying producer..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow
kubectl apply -f k8s/02-producer.yaml
Write-Host "✓ Producer deployed" -ForegroundColor Green
Write-Host ""

Write-Host "Step 5: Deploying consumer..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow
kubectl apply -f k8s/03-consumer.yaml
Write-Host "✓ Consumer deployed" -ForegroundColor Green
Write-Host ""

Write-Host "Step 6: Waiting for pods to be ready..." -ForegroundColor Yellow
Write-Host "-----------------------------------" -ForegroundColor Yellow
try {
    kubectl wait --for=condition=ready pod -l app=order-producer -n kafka-exercises --timeout=60s
    kubectl wait --for=condition=ready pod -l app=order-consumer -n kafka-exercises --timeout=60s
    Write-Host "✓ All pods ready" -ForegroundColor Green
} catch {
    Write-Host "⚠ Pods taking longer than expected. Check status with:" -ForegroundColor Yellow
    Write-Host "  kubectl get pods -n kafka-exercises" -ForegroundColor White
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "✓ Deployment Complete!" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "View producer logs:" -ForegroundColor Yellow
Write-Host "  kubectl logs -f deployment/order-producer -n kafka-exercises" -ForegroundColor White
Write-Host ""
Write-Host "View consumer logs:" -ForegroundColor Yellow
Write-Host "  kubectl logs -f deployment/order-consumer -n kafka-exercises" -ForegroundColor White
Write-Host ""
Write-Host "Verify topic:" -ForegroundColor Yellow
Write-Host "  kubectl get kafkatopic orders-topic -n kafka-exercises" -ForegroundColor White
Write-Host ""
Write-Host "Check pod status:" -ForegroundColor Yellow
Write-Host "  kubectl get pods -l 'app in (order-producer,order-consumer)' -n kafka-exercises" -ForegroundColor White
Write-Host ""
Write-Host "Clean up:" -ForegroundColor Yellow
Write-Host "  kubectl delete -f k8s/" -ForegroundColor White
Write-Host ""

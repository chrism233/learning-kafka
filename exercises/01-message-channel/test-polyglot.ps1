# Exercise 01: Message Channel - Polyglot Build & Test (PowerShell)
# Build and deploy Python, Go, and Rust implementations side by side.
#
# Usage:
#   .\test-polyglot.ps1              # Build & deploy all languages
#   .\test-polyglot.ps1 -Lang go     # Build & deploy Go only
#   .\test-polyglot.ps1 -Lang rust   # Build & deploy Rust only
#   .\test-polyglot.ps1 -Lang python # Build & deploy Python only (default)

param(
    [ValidateSet("all", "python", "go", "rust")]
    [string]$Lang = "all"
)

$ErrorActionPreference = "Stop"

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Exercise 01: Message Channel (Polyglot)" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Check Kubernetes cluster
Write-Host "Checking Kubernetes cluster..." -ForegroundColor Yellow
try {
    kubectl cluster-info | Out-Null
    Write-Host "OK Kubernetes cluster is running" -ForegroundColor Green
} catch {
    Write-Host "X Kubernetes cluster not running" -ForegroundColor Red
    exit 1
}

# Check minikube
$usingMinikube = $false
try {
    $minikubeStatus = minikube status 2>$null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "OK Using minikube" -ForegroundColor Green
        $usingMinikube = $true
        & minikube docker-env | Invoke-Expression
    }
} catch {
    Write-Host "OK Using Docker Desktop or other Kubernetes" -ForegroundColor Green
}

Write-Host ""
Write-Host "Step 1: Creating namespace & topic..." -ForegroundColor Yellow
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-topic.yaml
Write-Host "OK Namespace and topic ready" -ForegroundColor Green
Start-Sleep -Seconds 3
Write-Host ""

# ------------------------------------------------------------------
# Python
# ------------------------------------------------------------------
if ($Lang -eq "all" -or $Lang -eq "python") {
    Write-Host "========== PYTHON ==========" -ForegroundColor Magenta
    Write-Host "Building Python images..." -ForegroundColor Cyan
    docker build -t order-producer:latest producer/
    docker build -t order-consumer:latest consumer/
    Write-Host "Deploying Python..." -ForegroundColor Cyan
    kubectl apply -f k8s/02-producer.yaml
    kubectl apply -f k8s/03-consumer.yaml
    Write-Host "OK Python deployed" -ForegroundColor Green
    Write-Host ""
}

# ------------------------------------------------------------------
# Go
# ------------------------------------------------------------------
if ($Lang -eq "all" -or $Lang -eq "go") {
    Write-Host "========== GO ==========" -ForegroundColor Blue
    Write-Host "Building Go images..." -ForegroundColor Cyan
    docker build -t order-producer-go:latest producer-go/
    docker build -t order-consumer-go:latest consumer-go/
    Write-Host "Deploying Go..." -ForegroundColor Cyan
    kubectl apply -f k8s/02-producer-go.yaml
    kubectl apply -f k8s/03-consumer-go.yaml
    Write-Host "OK Go deployed" -ForegroundColor Green
    Write-Host ""
}

# ------------------------------------------------------------------
# Rust
# ------------------------------------------------------------------
if ($Lang -eq "all" -or $Lang -eq "rust") {
    Write-Host "========== RUST ==========" -ForegroundColor DarkYellow
    Write-Host "Building Rust images (this takes longer the first time)..." -ForegroundColor Cyan
    docker build -t order-producer-rust:latest producer-rust/
    docker build -t order-consumer-rust:latest consumer-rust/
    Write-Host "Deploying Rust..." -ForegroundColor Cyan
    kubectl apply -f k8s/02-producer-rust.yaml
    kubectl apply -f k8s/03-consumer-rust.yaml
    Write-Host "OK Rust deployed" -ForegroundColor Green
    Write-Host ""
}

# ------------------------------------------------------------------
# Status
# ------------------------------------------------------------------
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Waiting for pods to start..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

kubectl get pods -n kafka-exercises -L language --sort-by=.metadata.name

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "View logs:" -ForegroundColor Yellow
Write-Host "  Python:  kubectl logs -f deployment/order-producer -n kafka-exercises"
Write-Host "  Go:      kubectl logs -f deployment/order-producer-go -n kafka-exercises"
Write-Host "  Rust:    kubectl logs -f deployment/order-producer-rust -n kafka-exercises"
Write-Host ""
Write-Host "Compare image sizes:" -ForegroundColor Yellow
Write-Host "  docker images | Select-String 'order-producer'"
Write-Host "==========================================" -ForegroundColor Cyan

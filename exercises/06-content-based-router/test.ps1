#!/usr/bin/env pwsh
# Content-Based Router Pattern - Test Script

Write-Host "🔀 Content-Based Router Pattern - Exercise 06" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan
Write-Host ""

# Navigate to exercise directory
$EXERCISE_DIR = Split-Path -Parent $PSScriptRoot
Set-Location $EXERCISE_DIR

function Build-Images {
    Write-Host "🏗️  Building Docker images..." -ForegroundColor Yellow
    
    # Build producer
    Write-Host "Building smart order router..." -ForegroundColor Green
    docker build -t cbr-producer:latest ./producer
    
    # Build consumers
    Write-Host "Building premium service..." -ForegroundColor Green
    docker build -t cbr-premium-consumer:latest ./consumers/premium-service
    
    Write-Host "Building basic service..." -ForegroundColor Green
    docker build -t cbr-basic-consumer:latest ./consumers/basic-service
    
    Write-Host "Building fraud service..." -ForegroundColor Green
    docker build -t cbr-fraud-consumer:latest ./consumers/fraud-service
    
    Write-Host "Building regional service..." -ForegroundColor Green
    docker build -t cbr-regional-consumer:latest ./consumers/regional-service
    
    Write-Host "✅ All images built" -ForegroundColor Green
    Write-Host ""
}

function Deploy-Resources {
    Write-Host "🚀 Deploying to Kubernetes..." -ForegroundColor Yellow
    
    Write-Host "Creating topics..." -ForegroundColor Green
    kubectl apply -f k8s/01-topics.yaml
    
    Write-Host "Waiting for topics to be ready..." -ForegroundColor Green
    Start-Sleep -Seconds 5
    
    Write-Host "Deploying producer..." -ForegroundColor Green
    kubectl apply -f k8s/02-producer.yaml
    
    Write-Host "Deploying consumers..." -ForegroundColor Green
    kubectl apply -f k8s/03-consumers.yaml
    
    Write-Host "✅ All resources deployed" -ForegroundColor Green
    Write-Host ""
}

function Show-Status {
    Write-Host "📊 Deployment Status" -ForegroundColor Yellow
    Write-Host "===================" -ForegroundColor Yellow
    
    Write-Host "`nTopics:" -ForegroundColor Cyan
    kubectl get kafkatopics | Select-String -Pattern "(NAME|premium-orders|basic-orders|high-value-orders|us-orders)"
    
    Write-Host "`nDeployments:" -ForegroundColor Cyan
    kubectl get deployments | Select-String -Pattern "(NAME|smart-order-router|premium-service|basic-service|fraud-service|regional-service)"
    
    Write-Host "`nPods:" -ForegroundColor Cyan
    kubectl get pods | Select-String -Pattern "(NAME|smart-order-router|premium-service|basic-service|fraud-service|regional-service)"
    
    Write-Host ""
}

function Show-ProducerLogs {
    Write-Host "📝 Producer Logs (routing decisions)" -ForegroundColor Yellow
    $POD = kubectl get pods -l app=smart-order-router -o jsonpath='{.items[0].metadata.name}' 2>$null
    if ($POD) {
        kubectl logs $POD --tail=30
    } else {
        Write-Host "Producer pod not found" -ForegroundColor Red
    }
    Write-Host ""
}

function Show-ConsumerLogs {
    param([string]$Service)
    
    Write-Host "📝 $Service Logs" -ForegroundColor Yellow
    $POD = kubectl get pods -l app=$Service -o jsonpath='{.items[0].metadata.name}' 2>$null
    if ($POD) {
        kubectl logs $POD --tail=20
    } else {
        Write-Host "$Service pod not found" -ForegroundColor Red
    }
    Write-Host ""
}

function Show-AllLogs {
    Show-ProducerLogs
    Show-ConsumerLogs "premium-service"
    Show-ConsumerLogs "basic-service"
    Show-ConsumerLogs "fraud-service"
    Show-ConsumerLogs "regional-service"
}

function Show-TopicStats {
    Write-Host "📊 Topic Statistics" -ForegroundColor Yellow
    Write-Host "==================" -ForegroundColor Yellow
    
    $KAFKA_POD = kubectl get pods -l app.kubernetes.io/name=kafka -o jsonpath='{.items[0].metadata.name}'
    
    $topics = @("premium-orders", "basic-orders", "high-value-orders", "us-orders")
    
    foreach ($topic in $topics) {
        Write-Host "`n$topic:" -ForegroundColor Cyan
        kubectl exec $KAFKA_POD -- bin/kafka-run-class.sh kafka.tools.GetOffsetShell `
            --broker-list localhost:9092 `
            --topic $topic | ForEach-Object {
                if ($_ -match ":(\d+)$") {
                    Write-Host "  Partition $($_ -replace '.*:(\d+):(\d+)$', '$1'): $($matches[1]) messages" -ForegroundColor Green
                }
            }
    }
    Write-Host ""
}

function Compare-Patterns {
    Write-Host "📚 Pattern Comparison: Message Filter vs Content-Based Router" -ForegroundColor Yellow
    Write-Host "==============================================================" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Exercise 05 (Message Filter):" -ForegroundColor Cyan
    Write-Host "  ❌ All services receive ALL messages" -ForegroundColor Red
    Write-Host "  ❌ Filtering happens at consumer (wasted bandwidth)" -ForegroundColor Red
    Write-Host "  ❌ Complex consumer logic" -ForegroundColor Red
    Write-Host ""
    Write-Host "Exercise 06 (Content-Based Router):" -ForegroundColor Cyan
    Write-Host "  ✅ Services receive only relevant messages" -ForegroundColor Green
    Write-Host "  ✅ Routing happens at producer (efficient)" -ForegroundColor Green
    Write-Host "  ✅ Simple consumer logic" -ForegroundColor Green
    Write-Host ""
    Write-Host "This is the Kafka way! 🎯" -ForegroundColor Magenta
    Write-Host ""
}

function Cleanup {
    Write-Host "🧹 Cleaning up..." -ForegroundColor Yellow
    
    kubectl delete -f k8s/03-consumers.yaml 2>$null
    kubectl delete -f k8s/02-producer.yaml 2>$null
    kubectl delete -f k8s/01-topics.yaml 2>$null
    
    Write-Host "✅ Cleanup complete" -ForegroundColor Green
    Write-Host ""
}

# Main menu
function Show-Menu {
    Write-Host ""
    Write-Host "Available commands:" -ForegroundColor Cyan
    Write-Host "  build           - Build all Docker images" -ForegroundColor White
    Write-Host "  deploy          - Deploy to Kubernetes" -ForegroundColor White
    Write-Host "  status          - Show deployment status" -ForegroundColor White
    Write-Host "  producer-logs   - Show producer logs (routing)" -ForegroundColor White
    Write-Host "  consumer-logs   - Show all consumer logs" -ForegroundColor White
    Write-Host "  all-logs        - Show all logs" -ForegroundColor White
    Write-Host "  topic-stats     - Show topic message counts" -ForegroundColor White
    Write-Host "  compare         - Compare with Message Filter pattern" -ForegroundColor White
    Write-Host "  cleanup         - Remove all resources" -ForegroundColor White
    Write-Host "  full            - Build, deploy, and show status" -ForegroundColor White
    Write-Host ""
}

# Parse command line arguments
if ($args.Count -eq 0) {
    Show-Menu
    exit 0
}

switch ($args[0]) {
    "build" { Build-Images }
    "deploy" { Deploy-Resources }
    "status" { Show-Status }
    "producer-logs" { Show-ProducerLogs }
    "consumer-logs" { 
        Show-ConsumerLogs "premium-service"
        Show-ConsumerLogs "basic-service"
        Show-ConsumerLogs "fraud-service"
        Show-ConsumerLogs "regional-service"
    }
    "all-logs" { Show-AllLogs }
    "topic-stats" { Show-TopicStats }
    "compare" { Compare-Patterns }
    "cleanup" { Cleanup }
    "full" {
        Build-Images
        Deploy-Resources
        Start-Sleep -Seconds 10
        Show-Status
        Write-Host "Wait 30 seconds for messages to flow, then run: .\test.ps1 all-logs" -ForegroundColor Cyan
    }
    default {
        Write-Host "Unknown command: $($args[0])" -ForegroundColor Red
        Show-Menu
    }
}

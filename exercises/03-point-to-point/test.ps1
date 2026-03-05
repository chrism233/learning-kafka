#!/usr/bin/env pwsh
# Test script for Exercise 03: Point-to-Point Channel (Competing Consumers)

Write-Host "================================================" -ForegroundColor Cyan
Write-Host "Exercise 03: Point-to-Point Channel" -ForegroundColor Cyan
Write-Host "          (Competing Consumers)" -ForegroundColor Cyan
Write-Host "================================================" -ForegroundColor Cyan
Write-Host ""

# Check if kubectl is available
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) {
    Write-Host "❌ kubectl not found. Please install kubectl." -ForegroundColor Red
    exit 1
}

Write-Host "Step 1: Building Docker images..." -ForegroundColor Yellow

# Build producer image
Write-Host "  Building job-producer..." -ForegroundColor Gray
docker build -t job-producer:latest ./producer
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build producer image" -ForegroundColor Red
    exit 1
}

# Build consumer image
Write-Host "  Building job-consumer..." -ForegroundColor Gray
docker build -t job-consumer:latest ./consumer
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to build consumer image" -ForegroundColor Red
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

# Deploy consumers (3 replicas)
Write-Host "  Deploying consumers (3 workers)..." -ForegroundColor Gray
kubectl apply -f k8s/03-consumer.yaml

Write-Host "✅ Deployments created" -ForegroundColor Green
Write-Host ""

Write-Host "Step 3: Waiting for pods to be ready..." -ForegroundColor Yellow
Write-Host "  (This may take 30-60 seconds)" -ForegroundColor Gray
Write-Host ""

Start-Sleep -Seconds 10

# Wait for producer
Write-Host "  Waiting for producer..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/job-producer -n kafka

# Wait for consumers
Write-Host "  Waiting for consumers..." -ForegroundColor Gray
kubectl wait --for=condition=available --timeout=120s deployment/job-consumer -n kafka

Write-Host "✅ All pods are running" -ForegroundColor Green
Write-Host ""

Write-Host "Step 4: Verifying deployment..." -ForegroundColor Yellow
kubectl get pods -n kafka | Select-String -Pattern "job-producer|job-consumer"
Write-Host ""

Write-Host "Step 5: Checking consumer group..." -ForegroundColor Yellow
Start-Sleep -Seconds 15

$groupInfo = kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group job-processor-group 2>$null

if ($groupInfo) {
    Write-Host "✅ Consumer group details:" -ForegroundColor Green
    Write-Host $groupInfo
} else {
    Write-Host "⚠️  Consumer group not yet visible (may take a moment)" -ForegroundColor Yellow
}
Write-Host ""

Write-Host "================================================" -ForegroundColor Cyan
Write-Host "✅ Exercise 03 Setup Complete!" -ForegroundColor Green
Write-Host "================================================" -ForegroundColor Cyan
Write-Host ""

Write-Host "🎯 Key Observations:" -ForegroundColor Yellow
Write-Host ""
Write-Host "1. THREE consumers in the SAME group 'job-processor-group'" -ForegroundColor Cyan
Write-Host "2. Jobs are DISTRIBUTED across the 3 workers" -ForegroundColor Cyan
Write-Host "3. Each job processed by EXACTLY ONE worker" -ForegroundColor Cyan
Write-Host "4. This is LOAD BALANCING via competing consumers!" -ForegroundColor Cyan
Write-Host ""

Write-Host "📊 Monitoring Commands:" -ForegroundColor Yellow
Write-Host ""
Write-Host "View producer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f deployment/job-producer -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View all consumer pods:" -ForegroundColor Gray
Write-Host "  kubectl get pods -n kafka -l app=job-consumer" -ForegroundColor White
Write-Host ""
Write-Host "View specific consumer logs:" -ForegroundColor Gray
Write-Host "  kubectl logs -f <pod-name> -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "View all consumer logs (in separate windows):" -ForegroundColor Gray
Write-Host '  $pods = kubectl get pods -n kafka -l app=job-consumer -o name' -ForegroundColor White
Write-Host '  foreach ($pod in $pods) {' -ForegroundColor White
Write-Host '    Start-Process powershell -ArgumentList "-NoExit", "-Command", "kubectl logs -f $pod -n kafka"' -ForegroundColor White
Write-Host '  }' -ForegroundColor White
Write-Host ""
Write-Host "Check consumer group (partition assignment):" -ForegroundColor Gray
Write-Host "  kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group job-processor-group" -ForegroundColor White
Write-Host ""
Write-Host "Scale consumers up:" -ForegroundColor Gray
Write-Host "  kubectl scale deployment job-consumer --replicas=5 -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "Scale consumers down:" -ForegroundColor Gray
Write-Host "  kubectl scale deployment job-consumer --replicas=1 -n kafka" -ForegroundColor White
Write-Host ""
Write-Host "Test rebalancing (delete a consumer):" -ForegroundColor Gray
Write-Host '  kubectl delete pod <pod-name> -n kafka' -ForegroundColor White
Write-Host "  # Watch other consumers take over its partitions!" -ForegroundColor White
Write-Host ""
Write-Host "Cleanup:" -ForegroundColor Gray
Write-Host "  kubectl delete -f k8s/" -ForegroundColor White
Write-Host ""

Write-Host "🧪 Try These Experiments:" -ForegroundColor Cyan
Write-Host ""
Write-Host "1. Scale to 1 consumer and watch it process ALL jobs" -ForegroundColor White
Write-Host "2. Scale to 5 consumers and watch partition assignment (2 will be idle!)" -ForegroundColor White
Write-Host "3. Delete a consumer pod and watch rebalancing" -ForegroundColor White
Write-Host "4. Compare logs - each consumer processes DIFFERENT jobs" -ForegroundColor White
Write-Host ""

Write-Host "📖 Compare with Exercise 02:" -ForegroundColor Yellow
Write-Host "  Ex 02: Different groups → ALL get SAME messages (pub-sub)" -ForegroundColor White
Write-Host "  Ex 03: Same group → Each gets DIFFERENT messages (load balancing)" -ForegroundColor White
Write-Host ""

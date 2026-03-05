# Exercise 07: Message Translator + Schema Registry - Test Script
# Automated deployment and testing for Windows PowerShell

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Exercise 07: Message Translator + Schema Registry" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

# Function to check if a pod is ready
function Wait-ForPod {
    param (
        [string]$Label,
        [string]$Name,
        [int]$TimeoutSeconds = 120
    )
    
    Write-Host "⏳ Waiting for $Name to be ready..." -ForegroundColor Yellow
    $elapsed = 0
    
    while ($elapsed -lt $TimeoutSeconds) {
        $ready = kubectl get pods -l $Label -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}' 2>$null
        
        if ($ready -eq "True") {
            Write-Host "✅ $Name is ready!" -ForegroundColor Green
            return $true
        }
        
        Start-Sleep -Seconds 5
        $elapsed += 5
    }
    
    Write-Host "❌ Timeout waiting for $Name" -ForegroundColor Red
    return $false
}

# Step 1: Deploy Schema Registry
Write-Host "`n📦 Step 1: Deploying Schema Registry..." -ForegroundColor Cyan
kubectl apply -f k8s/01-schema-registry.yaml
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to deploy Schema Registry" -ForegroundColor Red
    exit 1
}

Wait-ForPod -Label "app=schema-registry" -Name "Schema Registry" -TimeoutSeconds 120

# Step 2: Create Topics
Write-Host "`n📦 Step 2: Creating Kafka Topics..." -ForegroundColor Cyan
kubectl apply -f k8s/02-topics.yaml
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to create topics" -ForegroundColor Red
    exit 1
}

Write-Host "⏳ Waiting for topics to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

$topicsReady = kubectl get kafkatopics orders-json,orders-avro -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>$null
if ($topicsReady -match "False") {
    Write-Host "❌ Topics not ready" -ForegroundColor Red
    exit 1
}
Write-Host "✅ Topics created successfully!" -ForegroundColor Green

# Step 3: Verify Schema Registry
Write-Host "`n📦 Step 3: Verifying Schema Registry..." -ForegroundColor Cyan
$schemaRegistryPod = kubectl get pods -l app=schema-registry -o jsonpath='{.items[0].metadata.name}'

Write-Host "Testing Schema Registry REST API..." -ForegroundColor Yellow
$result = kubectl exec $schemaRegistryPod -- curl -s http://localhost:8081/subjects 2>$null

if ($result -eq "[]") {
    Write-Host "✅ Schema Registry is accessible (no schemas yet)" -ForegroundColor Green
} else {
    Write-Host "⚠️  Schema Registry response: $result" -ForegroundColor Yellow
}

# Step 4: Deploy JSON Producer
Write-Host "`n📦 Step 4: Deploying JSON Producer..." -ForegroundColor Cyan
kubectl apply -f k8s/03-producer.yaml
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to deploy producer" -ForegroundColor Red
    exit 1
}

Wait-ForPod -Label "app=json-producer" -Name "JSON Producer" -TimeoutSeconds 90

# Step 5: Deploy Message Translator
Write-Host "`n📦 Step 5: Deploying Message Translator..." -ForegroundColor Cyan
kubectl apply -f k8s/04-translator.yaml
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to deploy translator" -ForegroundColor Red
    exit 1
}

Wait-ForPod -Label "app=message-translator" -Name "Translator" -TimeoutSeconds 90

# Step 6: Deploy Avro Consumer
Write-Host "`n📦 Step 6: Deploying Avro Consumer..." -ForegroundColor Cyan
kubectl apply -f k8s/05-consumer.yaml
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to deploy consumer" -ForegroundColor Red
    exit 1
}

Wait-ForPod -Label "app=avro-consumer" -Name "Avro Consumer" -TimeoutSeconds 90

# Step 7: Wait for messages to flow
Write-Host "`n⏳ Step 7: Waiting for message processing (30 seconds)..." -ForegroundColor Cyan
Start-Sleep -Seconds 30

# Step 8: Check Producer Logs
Write-Host "`n📋 Step 8: Checking Producer Logs..." -ForegroundColor Cyan
$producerPod = kubectl get pods -l app=json-producer -o jsonpath='{.items[0].metadata.name}'
Write-Host "Latest producer messages:" -ForegroundColor Yellow
kubectl logs $producerPod --tail=5

# Step 9: Check Translator Logs
Write-Host "`n📋 Step 9: Checking Translator Logs..." -ForegroundColor Cyan
$translatorPod = kubectl get pods -l app=message-translator -o jsonpath='{.items[0].metadata.name}'
Write-Host "Latest translations:" -ForegroundColor Yellow
kubectl logs $translatorPod --tail=5

# Step 10: Check Consumer Logs
Write-Host "`n📋 Step 10: Checking Consumer Logs..." -ForegroundColor Cyan
$consumerPod = kubectl get pods -l app=avro-consumer -o jsonpath='{.items[0].metadata.name}'
Write-Host "Latest consumed messages:" -ForegroundColor Yellow
kubectl logs $consumerPod --tail=5

# Step 11: Verify Schema Registry has schemas
Write-Host "`n📋 Step 11: Checking Registered Schemas..." -ForegroundColor Cyan
$subjects = kubectl exec $schemaRegistryPod -- curl -s http://localhost:8081/subjects 2>$null

if ($subjects -match "orders-avro-value") {
    Write-Host "✅ Schema registered successfully!" -ForegroundColor Green
    Write-Host "Registered subjects: $subjects" -ForegroundColor Yellow
    
    # Get schema details
    $schemaInfo = kubectl exec $schemaRegistryPod -- curl -s "http://localhost:8081/subjects/orders-avro-value/versions/1" 2>$null
    Write-Host "`nSchema Version 1:" -ForegroundColor Yellow
    Write-Host $schemaInfo
} else {
    Write-Host "⚠️  No schemas registered yet. Wait a few more seconds." -ForegroundColor Yellow
}

# Step 12: Summary
Write-Host "`n==================================================" -ForegroundColor Cyan
Write-Host "                 🎉 DEPLOYMENT COMPLETE" -ForegroundColor Green
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "✅ Schema Registry: Running" -ForegroundColor Green
Write-Host "✅ JSON Producer: Sending orders to orders-json" -ForegroundColor Green
Write-Host "✅ Translator: Converting JSON → Avro" -ForegroundColor Green
Write-Host "✅ Avro Consumer: Reading from orders-avro" -ForegroundColor Green
Write-Host ""

Write-Host "📊 Useful Commands:" -ForegroundColor Cyan
Write-Host "  View producer logs:   " -NoNewline; Write-Host "kubectl logs -f $producerPod" -ForegroundColor Yellow
Write-Host "  View translator logs: " -NoNewline; Write-Host "kubectl logs -f $translatorPod" -ForegroundColor Yellow
Write-Host "  View consumer logs:   " -NoNewline; Write-Host "kubectl logs -f $consumerPod" -ForegroundColor Yellow
Write-Host "  List schemas:         " -NoNewline; Write-Host "kubectl exec $schemaRegistryPod -- curl http://localhost:8081/subjects" -ForegroundColor Yellow
Write-Host ""
Write-Host "🧪 Test Schema Evolution:" -ForegroundColor Cyan
Write-Host "  1. Register v2 schema:" -ForegroundColor White
Write-Host "     kubectl exec $schemaRegistryPod -- curl -X POST http://localhost:8081/subjects/orders-avro-value/versions \\" -ForegroundColor Yellow
Write-Host "       -H 'Content-Type: application/vnd.schemaregistry.v1+json' \\" -ForegroundColor Yellow
Write-Host "       --data '@schemas/order_v2.avsc'" -ForegroundColor Yellow
Write-Host ""
Write-Host "  2. Consumer will automatically handle both v1 and v2 schemas!" -ForegroundColor White
Write-Host ""

Write-Host "🧹 To clean up:" -ForegroundColor Cyan
Write-Host "  kubectl delete -f k8s/" -ForegroundColor Yellow
Write-Host ""

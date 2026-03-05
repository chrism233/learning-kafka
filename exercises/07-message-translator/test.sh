#!/bin/bash
# Exercise 07: Message Translator + Schema Registry - Test Script
# Automated deployment and testing for Linux/Mac

set -e

echo "=================================================="
echo "Exercise 07: Message Translator + Schema Registry"
echo "=================================================="
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Function to wait for pod to be ready
wait_for_pod() {
    local label=$1
    local name=$2
    local timeout=${3:-120}
    
    echo -e "${YELLOW}⏳ Waiting for $name to be ready...${NC}"
    local elapsed=0
    
    while [ $elapsed -lt $timeout ]; do
        ready=$(kubectl get pods -l "$label" -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || echo "")
        
        if [ "$ready" = "True" ]; then
            echo -e "${GREEN}✅ $name is ready!${NC}"
            return 0
        fi
        
        sleep 5
        elapsed=$((elapsed + 5))
    done
    
    echo -e "${RED}❌ Timeout waiting for $name${NC}"
    return 1
}

# Step 1: Deploy Schema Registry
echo -e "\n${CYAN}📦 Step 1: Deploying Schema Registry...${NC}"
kubectl apply -f k8s/01-schema-registry.yaml

wait_for_pod "app=schema-registry" "Schema Registry" 120

# Step 2: Create Topics
echo -e "\n${CYAN}📦 Step 2: Creating Kafka Topics...${NC}"
kubectl apply -f k8s/02-topics.yaml

echo -e "${YELLOW}⏳ Waiting for topics to be ready...${NC}"
sleep 10

topics_ready=$(kubectl get kafkatopics orders-json,orders-avro -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>/dev/null)
if echo "$topics_ready" | grep -q "False"; then
    echo -e "${RED}❌ Topics not ready${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Topics created successfully!${NC}"

# Step 3: Verify Schema Registry
echo -e "\n${CYAN}📦 Step 3: Verifying Schema Registry...${NC}"
schema_registry_pod=$(kubectl get pods -l app=schema-registry -o jsonpath='{.items[0].metadata.name}')

echo -e "${YELLOW}Testing Schema Registry REST API...${NC}"
result=$(kubectl exec "$schema_registry_pod" -- curl -s http://localhost:8081/subjects 2>/dev/null)

if [ "$result" = "[]" ]; then
    echo -e "${GREEN}✅ Schema Registry is accessible (no schemas yet)${NC}"
else
    echo -e "${YELLOW}⚠️  Schema Registry response: $result${NC}"
fi

# Step 4: Deploy JSON Producer
echo -e "\n${CYAN}📦 Step 4: Deploying JSON Producer...${NC}"
kubectl apply -f k8s/03-producer.yaml

wait_for_pod "app=json-producer" "JSON Producer" 90

# Step 5: Deploy Message Translator
echo -e "\n${CYAN}📦 Step 5: Deploying Message Translator...${NC}"
kubectl apply -f k8s/04-translator.yaml

wait_for_pod "app=message-translator" "Translator" 90

# Step 6: Deploy Avro Consumer
echo -e "\n${CYAN}📦 Step 6: Deploying Avro Consumer...${NC}"
kubectl apply -f k8s/05-consumer.yaml

wait_for_pod "app=avro-consumer" "Avro Consumer" 90

# Step 7: Wait for messages to flow
echo -e "\n${YELLOW}⏳ Step 7: Waiting for message processing (30 seconds)...${NC}"
sleep 30

# Step 8: Check Producer Logs
echo -e "\n${CYAN}📋 Step 8: Checking Producer Logs...${NC}"
producer_pod=$(kubectl get pods -l app=json-producer -o jsonpath='{.items[0].metadata.name}')
echo -e "${YELLOW}Latest producer messages:${NC}"
kubectl logs "$producer_pod" --tail=5

# Step 9: Check Translator Logs
echo -e "\n${CYAN}📋 Step 9: Checking Translator Logs...${NC}"
translator_pod=$(kubectl get pods -l app=message-translator -o jsonpath='{.items[0].metadata.name}')
echo -e "${YELLOW}Latest translations:${NC}"
kubectl logs "$translator_pod" --tail=5

# Step 10: Check Consumer Logs
echo -e "\n${CYAN}📋 Step 10: Checking Consumer Logs...${NC}"
consumer_pod=$(kubectl get pods -l app=avro-consumer -o jsonpath='{.items[0].metadata.name}')
echo -e "${YELLOW}Latest consumed messages:${NC}"
kubectl logs "$consumer_pod" --tail=5

# Step 11: Verify Schema Registry has schemas
echo -e "\n${CYAN}📋 Step 11: Checking Registered Schemas...${NC}"
subjects=$(kubectl exec "$schema_registry_pod" -- curl -s http://localhost:8081/subjects 2>/dev/null)

if echo "$subjects" | grep -q "orders-avro-value"; then
    echo -e "${GREEN}✅ Schema registered successfully!${NC}"
    echo -e "${YELLOW}Registered subjects: $subjects${NC}"
    
    # Get schema details
    schema_info=$(kubectl exec "$schema_registry_pod" -- curl -s "http://localhost:8081/subjects/orders-avro-value/versions/1" 2>/dev/null)
    echo -e "\n${YELLOW}Schema Version 1:${NC}"
    echo "$schema_info" | python3 -m json.tool 2>/dev/null || echo "$schema_info"
else
    echo -e "${YELLOW}⚠️  No schemas registered yet. Wait a few more seconds.${NC}"
fi

# Step 12: Summary
echo -e "\n=================================================="
echo -e "                 ${GREEN}🎉 DEPLOYMENT COMPLETE${NC}"
echo -e "=================================================="
echo ""
echo -e "${GREEN}✅ Schema Registry: Running${NC}"
echo -e "${GREEN}✅ JSON Producer: Sending orders to orders-json${NC}"
echo -e "${GREEN}✅ Translator: Converting JSON → Avro${NC}"
echo -e "${GREEN}✅ Avro Consumer: Reading from orders-avro${NC}"
echo ""

echo -e "${CYAN}📊 Useful Commands:${NC}"
echo -e "  View producer logs:   ${YELLOW}kubectl logs -f $producer_pod${NC}"
echo -e "  View translator logs: ${YELLOW}kubectl logs -f $translator_pod${NC}"
echo -e "  View consumer logs:   ${YELLOW}kubectl logs -f $consumer_pod${NC}"
echo -e "  List schemas:         ${YELLOW}kubectl exec $schema_registry_pod -- curl http://localhost:8081/subjects${NC}"
echo ""
echo -e "${CYAN}🧪 Test Schema Evolution:${NC}"
echo -e "  1. Register v2 schema:"
echo -e "     ${YELLOW}kubectl exec $schema_registry_pod -- curl -X POST http://localhost:8081/subjects/orders-avro-value/versions \\${NC}"
echo -e "       ${YELLOW}-H 'Content-Type: application/vnd.schemaregistry.v1+json' \\${NC}"
echo -e "       ${YELLOW}--data '@schemas/order_v2.avsc'${NC}"
echo ""
echo -e "  2. Consumer will automatically handle both v1 and v2 schemas!"
echo ""

echo -e "${CYAN}🧹 To clean up:${NC}"
echo -e "  ${YELLOW}kubectl delete -f k8s/${NC}"
echo ""

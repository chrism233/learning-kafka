#!/bin/bash
# Test script for Exercise 05: Message Filter Pattern

set -e

# Colors
CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
GRAY='\033[0;37m'
WHITE='\033[1;37m'
NC='\033[0m'

echo -e "${CYAN}========================================"
echo -e "Exercise 05: Message Filter Pattern"
echo -e "========================================${NC}"
echo ""

# Check kubectl
if ! command -v kubectl &> /dev/null; then
    echo -e "${RED}❌ kubectl not found. Please install kubectl.${NC}"
    exit 1
fi

echo -e "${YELLOW}Step 1: Building Docker images...${NC}"

echo -e "${GRAY}  Building order-producer-filter...${NC}"
docker build -t order-producer-filter:latest ./producer

echo -e "${GRAY}  Building high-value-filter...${NC}"
docker build -t high-value-filter:latest ./consumers/high-value-service

echo -e "${GRAY}  Building premium-filter...${NC}"
docker build -t premium-filter:latest ./consumers/premium-service

echo -e "${GRAY}  Building regional-filter...${NC}"
docker build -t regional-filter:latest ./consumers/regional-service

echo -e "${GREEN}✅ Images built successfully${NC}"
echo ""

echo -e "${YELLOW}Step 2: Deploying to Kubernetes...${NC}"

echo -e "${GRAY}  Creating topic...${NC}"
kubectl apply -f k8s/01-topic.yaml
sleep 5

echo -e "${GRAY}  Deploying producer...${NC}"
kubectl apply -f k8s/02-producer.yaml

echo -e "${GRAY}  Deploying filter consumers...${NC}"
kubectl apply -f k8s/03-consumers.yaml

echo -e "${GREEN}✅ Deployments created${NC}"
echo ""

echo -e "${YELLOW}Step 3: Waiting for pods to be ready...${NC}"
echo -e "${GRAY}  (This may take 30-60 seconds)${NC}"
echo ""

sleep 10

echo -e "${GRAY}  Waiting for producer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/order-producer-filter -n kafka

echo -e "${GRAY}  Waiting for high-value filter...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/high-value-filter -n kafka

echo -e "${GRAY}  Waiting for premium filter...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/premium-filter -n kafka

echo -e "${GRAY}  Waiting for regional filter...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/regional-filter -n kafka

echo -e "${GREEN}✅ All pods are running${NC}"
echo ""

echo -e "${YELLOW}Step 4: Verifying deployment...${NC}"
kubectl get pods -n kafka | grep -E "producer-filter|value-filter|premium-filter|regional-filter"
echo ""

echo -e "${YELLOW}Step 5: Checking consumer groups...${NC}"
sleep 10

if kubectl exec my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "high-value|premium|regional"; then
    echo -e "${GREEN}✅ Consumer groups created${NC}"
else
    echo -e "${YELLOW}⚠️  Consumer groups not yet visible (may take a moment)${NC}"
fi
echo ""

echo -e "${CYAN}========================================"
echo -e "✅ Exercise 05 Setup Complete!"
echo -e "========================================${NC}"
echo ""

echo -e "${YELLOW}📊 Monitoring Commands:${NC}"
echo ""
echo -e "${GRAY}View producer logs:${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/order-producer-filter -n kafka${NC}"
echo ""
echo -e "${GRAY}View high-value filter logs:${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/high-value-filter -n kafka${NC}"
echo ""
echo -e "${GRAY}View premium filter logs:${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/premium-filter -n kafka${NC}"
echo ""
echo -e "${GRAY}View regional filter logs:${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/regional-filter -n kafka${NC}"
echo ""
echo -e "${GRAY}View all filter logs in parallel (separate terminals):${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/high-value-filter -n kafka &${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/premium-filter -n kafka &${NC}"
echo -e "${WHITE}  kubectl logs -f deployment/regional-filter -n kafka &${NC}"
echo ""
echo -e "${GRAY}Check filter statistics:${NC}"
echo -e "${WHITE}  kubectl logs deployment/high-value-filter -n kafka | grep 'STATISTICS'${NC}"
echo ""
echo -e "${GRAY}Check consumer group lag:${NC}"
echo -e "${WHITE}  kubectl exec my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group high-value-orders-group${NC}"
echo ""
echo -e "${GRAY}Cleanup:${NC}"
echo -e "${WHITE}  kubectl delete -f k8s/${NC}"
echo ""

echo -e "${CYAN}🎓 Key Observations:"
echo -e "   1. Same topic, different filters!"
echo -e "   2. Each consumer only processes messages matching its criteria"
echo -e "   3. Watch filter pass rates in statistics"
echo -e "   4. Notice some orders match multiple filters${NC}"
echo ""

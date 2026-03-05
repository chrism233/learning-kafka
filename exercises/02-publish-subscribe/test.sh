#!/bin/bash
# Test script for Exercise 02: Publish-Subscribe Channel

set -e

# Colors
CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
GRAY='\033[0;37m'
NC='\033[0m' # No Color

echo -e "${CYAN}========================================${NC}"
echo -e "${CYAN}Exercise 02: Publish-Subscribe Channel${NC}"
echo -e "${CYAN}========================================${NC}"
echo ""

# Check if kubectl is available
if ! command -v kubectl &> /dev/null; then
    echo -e "${RED}❌ kubectl not found. Please install kubectl.${NC}"
    exit 1
fi

echo -e "${YELLOW}Step 1: Building Docker images...${NC}"

# Build producer image
echo -e "${GRAY}  Building order-producer...${NC}"
docker build -t order-producer:latest ./producer

# Build consumer images
echo -e "${GRAY}  Building email-consumer...${NC}"
docker build -t email-consumer:latest ./consumers/email-service

echo -e "${GRAY}  Building analytics-consumer...${NC}"
docker build -t analytics-consumer:latest ./consumers/analytics-service

echo -e "${GRAY}  Building inventory-consumer...${NC}"
docker build -t inventory-consumer:latest ./consumers/inventory-service

echo -e "${GREEN}✅ Images built successfully${NC}"
echo ""

echo -e "${YELLOW}Step 2: Deploying to Kubernetes...${NC}"

# Create topic
echo -e "${GRAY}  Creating topic...${NC}"
kubectl apply -f k8s/01-topic.yaml
sleep 5

# Deploy producer
echo -e "${GRAY}  Deploying producer...${NC}"
kubectl apply -f k8s/02-producer.yaml

# Deploy consumers
echo -e "${GRAY}  Deploying consumers...${NC}"
kubectl apply -f k8s/03-consumers.yaml

echo -e "${GREEN}✅ Deployments created${NC}"
echo ""

echo -e "${YELLOW}Step 3: Waiting for pods to be ready...${NC}"
echo -e "${GRAY}  (This may take 30-60 seconds)${NC}"
echo ""

sleep 10

# Wait for producer
echo -e "${GRAY}  Waiting for producer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/order-producer -n kafka

# Wait for consumers
echo -e "${GRAY}  Waiting for email consumer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/email-consumer -n kafka

echo -e "${GRAY}  Waiting for analytics consumer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/analytics-consumer -n kafka

echo -e "${GRAY}  Waiting for inventory consumer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/inventory-consumer -n kafka

echo -e "${GREEN}✅ All pods are running${NC}"
echo ""

echo -e "${YELLOW}Step 4: Verifying deployment...${NC}"
kubectl get pods -n kafka | grep -E "order-producer|email-consumer|analytics-consumer|inventory-consumer"
echo ""

echo -e "${YELLOW}Step 5: Checking consumer groups...${NC}"
sleep 10

if kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "email|analytics|inventory" > /dev/null; then
    echo -e "${GREEN}✅ Consumer groups created:${NC}"
    kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>/dev/null | grep -E "email|analytics|inventory" | while read group; do
        echo -e "${GRAY}  - $group${NC}"
    done
else
    echo -e "${YELLOW}⚠️  Consumer groups not yet visible (may take a moment)${NC}"
fi
echo ""

echo -e "${CYAN}========================================${NC}"
echo -e "${GREEN}✅ Exercise 02 Setup Complete!${NC}"
echo -e "${CYAN}========================================${NC}"
echo ""

echo -e "${YELLOW}📊 Monitoring Commands:${NC}"
echo ""
echo -e "${GRAY}View producer logs:${NC}"
echo -e "  kubectl logs -f deployment/order-producer -n kafka"
echo ""
echo -e "${GRAY}View email consumer logs:${NC}"
echo -e "  kubectl logs -f deployment/email-consumer -n kafka"
echo ""
echo -e "${GRAY}View analytics consumer logs:${NC}"
echo -e "  kubectl logs -f deployment/analytics-consumer -n kafka"
echo ""
echo -e "${GRAY}View inventory consumer logs:${NC}"
echo -e "  kubectl logs -f deployment/inventory-consumer -n kafka"
echo ""
echo -e "${GRAY}View all consumer logs in parallel (in separate terminals):${NC}"
echo -e "  kubectl logs -f deployment/email-consumer -n kafka &"
echo -e "  kubectl logs -f deployment/analytics-consumer -n kafka &"
echo -e "  kubectl logs -f deployment/inventory-consumer -n kafka &"
echo ""
echo -e "${GRAY}Check consumer group status:${NC}"
echo -e "  kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group email-service-group"
echo ""
echo -e "${GRAY}Cleanup:${NC}"
echo -e "  kubectl delete -f k8s/"
echo ""

echo -e "${CYAN}🎓 Observe that ALL THREE consumers receive EVERY message!${NC}"
echo -e "${CYAN}   This is the Publish-Subscribe pattern in action.${NC}"
echo ""

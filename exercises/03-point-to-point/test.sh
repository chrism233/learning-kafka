#!/bin/bash
# Test script for Exercise 03: Point-to-Point Channel (Competing Consumers)

set -e

# Colors
CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
GRAY='\033[0;37m'
WHITE='\033[1;37m'
NC='\033[0m' # No Color

echo -e "${CYAN}================================================${NC}"
echo -e "${CYAN}Exercise 03: Point-to-Point Channel${NC}"
echo -e "${CYAN}          (Competing Consumers)${NC}"
echo -e "${CYAN}================================================${NC}"
echo ""

# Check if kubectl is available
if ! command -v kubectl &> /dev/null; then
    echo -e "${RED}❌ kubectl not found. Please install kubectl.${NC}"
    exit 1
fi

echo -e "${YELLOW}Step 1: Building Docker images...${NC}"

# Build producer image
echo -e "${GRAY}  Building job-producer...${NC}"
docker build -t job-producer:latest ./producer

# Build consumer image
echo -e "${GRAY}  Building job-consumer...${NC}"
docker build -t job-consumer:latest ./consumer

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

# Deploy consumers (3 replicas)
echo -e "${GRAY}  Deploying consumers (3 workers)...${NC}"
kubectl apply -f k8s/03-consumer.yaml

echo -e "${GREEN}✅ Deployments created${NC}"
echo ""

echo -e "${YELLOW}Step 3: Waiting for pods to be ready...${NC}"
echo -e "${GRAY}  (This may take 30-60 seconds)${NC}"
echo ""

sleep 10

# Wait for producer
echo -e "${GRAY}  Waiting for producer...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/job-producer -n kafka

# Wait for consumers
echo -e "${GRAY}  Waiting for consumers...${NC}"
kubectl wait --for=condition=available --timeout=120s deployment/job-consumer -n kafka

echo -e "${GREEN}✅ All pods are running${NC}"
echo ""

echo -e "${YELLOW}Step 4: Verifying deployment...${NC}"
kubectl get pods -n kafka | grep -E "job-producer|job-consumer"
echo ""

echo -e "${YELLOW}Step 5: Checking consumer group...${NC}"
sleep 15

if kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group job-processor-group 2>/dev/null; then
    echo -e "${GREEN}✅ Consumer group is active${NC}"
else
    echo -e "${YELLOW}⚠️  Consumer group not yet visible (may take a moment)${NC}"
fi
echo ""

echo -e "${CYAN}================================================${NC}"
echo -e "${GREEN}✅ Exercise 03 Setup Complete!${NC}"
echo -e "${CYAN}================================================${NC}"
echo ""

echo -e "${YELLOW}🎯 Key Observations:${NC}"
echo ""
echo -e "${CYAN}1. THREE consumers in the SAME group 'job-processor-group'${NC}"
echo -e "${CYAN}2. Jobs are DISTRIBUTED across the 3 workers${NC}"
echo -e "${CYAN}3. Each job processed by EXACTLY ONE worker${NC}"
echo -e "${CYAN}4. This is LOAD BALANCING via competing consumers!${NC}"
echo ""

echo -e "${YELLOW}📊 Monitoring Commands:${NC}"
echo ""
echo -e "${GRAY}View producer logs:${NC}"
echo -e "  kubectl logs -f deployment/job-producer -n kafka"
echo ""
echo -e "${GRAY}View all consumer pods:${NC}"
echo -e "  kubectl get pods -n kafka -l app=job-consumer"
echo ""
echo -e "${GRAY}View specific consumer logs:${NC}"
echo -e "  kubectl logs -f <pod-name> -n kafka"
echo ""
echo -e "${GRAY}View all consumer logs (in separate terminals):${NC}"
echo -e '  for pod in \$(kubectl get pods -n kafka -l app=job-consumer -o name); do'
echo -e '    kubectl logs -f \$pod -n kafka &'
echo -e '  done'
echo ""
echo -e "${GRAY}Check consumer group (partition assignment):${NC}"
echo -e "  kubectl exec -it my-cluster-kafka-pool-0 -n kafka -- kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group job-processor-group"
echo ""
echo -e "${GRAY}Scale consumers up:${NC}"
echo -e "  kubectl scale deployment job-consumer --replicas=5 -n kafka"
echo ""
echo -e "${GRAY}Scale consumers down:${NC}"
echo -e "  kubectl scale deployment job-consumer --replicas=1 -n kafka"
echo ""
echo -e "${GRAY}Test rebalancing (delete a consumer):${NC}"
echo -e "  kubectl delete pod <pod-name> -n kafka"
echo -e "  # Watch other consumers take over its partitions!"
echo ""
echo -e "${GRAY}Cleanup:${NC}"
echo -e "  kubectl delete -f k8s/"
echo ""

echo -e "${CYAN}🧪 Try These Experiments:${NC}"
echo ""
echo -e "${WHITE}1. Scale to 1 consumer and watch it process ALL jobs${NC}"
echo -e "${WHITE}2. Scale to 5 consumers and watch partition assignment (2 will be idle!)${NC}"
echo -e "${WHITE}3. Delete a consumer pod and watch rebalancing${NC}"
echo -e "${WHITE}4. Compare logs - each consumer processes DIFFERENT jobs${NC}"
echo ""

echo -e "${YELLOW}📖 Compare with Exercise 02:${NC}"
echo -e "${WHITE}  Ex 02: Different groups → ALL get SAME messages (pub-sub)${NC}"
echo -e "${WHITE}  Ex 03: Same group → Each gets DIFFERENT messages (load balancing)${NC}"
echo ""

# CKAD kubectl Imperative Commands Cheat Sheet

## Why Imperative Commands?

In the CKAD exam, **speed matters**. Instead of writing YAML from scratch:
1. Use `kubectl` to generate base YAML
2. Edit quickly with `vim` or `nano`
3. Apply and verify

This approach is **3-5x faster** than manual YAML writing!

---

## The Magic Flag: `--dry-run=client -o yaml`

This flag generates YAML **without** creating the resource:
```bash
kubectl create deployment web --image=nginx --dry-run=client -o yaml
```

Pipe to file for editing:
```bash
kubectl create deployment web --image=nginx --dry-run=client -o yaml > deployment.yaml
```

---

## Pods

### Create Pod
```bash
# Basic pod
kubectl run nginx --image=nginx

# With labels
kubectl run nginx --image=nginx --labels="app=web,tier=frontend"

# With command
kubectl run busybox --image=busybox --command -- sleep 3600

# With environment variables
kubectl run nginx --image=nginx --env="PORT=8080" --env="ENV=prod"

# Generate YAML
kubectl run nginx --image=nginx --dry-run=client -o yaml > pod.yaml
```

### Useful Pod Options
```bash
# Restart policy
kubectl run nginx --image=nginx --restart=Never  # Pod (not deployment)
kubectl run nginx --image=nginx --restart=Always # Controller will restart it

# Resource limits
kubectl run nginx --image=nginx --requests='cpu=100m,memory=256Mi' --limits='cpu=200m,memory=512Mi'

# Port exposure (creates service too)
kubectl run nginx --image=nginx --port=80 --expose
```

---

## Deployments

### Create Deployment
```bash
# Basic deployment
kubectl create deployment web --image=nginx

# With replicas
kubectl create deployment web --image=nginx --replicas=3

# Generate YAML
kubectl create deployment web --image=nginx --replicas=3 --dry-run=client -o yaml > deployment.yaml
```

### Modify Deployment
```bash
# Scale
kubectl scale deployment web --replicas=5

# Update image
kubectl set image deployment/web nginx=nginx:1.21

# Set environment variables
kubectl set env deployment/web KEY=value DB_HOST=mysql

# Set resource limits
kubectl set resources deployment/web --limits=cpu=200m,memory=512Mi --requests=cpu=100m,memory=256Mi

# Rollout commands
kubectl rollout status deployment/web
kubectl rollout history deployment/web
kubectl rollout undo deployment/web
kubectl rollout undo deployment/web --to-revision=2
```

---

## Services

### Create Service
```bash
# ClusterIP (default)
kubectl expose deployment web --port=80 --target-port=8080

# NodePort
kubectl expose deployment web --port=80 --type=NodePort

# LoadBalancer
kubectl expose deployment web --port=80 --type=LoadBalancer

# Generate YAML
kubectl expose deployment web --port=80 --dry-run=client -o yaml > service.yaml

# Alternative: create service from scratch
kubectl create service clusterip my-svc --tcp=80:8080 --dry-run=client -o yaml
kubectl create service nodeport my-svc --tcp=80:8080 --node-port=30080 --dry-run=client -o yaml
```

---

## ConfigMaps

### Create ConfigMap
```bash
# From literals
kubectl create configmap app-config --from-literal=DB_HOST=mysql --from-literal=DB_PORT=3306

# From file
kubectl create configmap app-config --from-file=config.properties

# From directory
kubectl create configmap app-config --from-file=configs/

# From env file
kubectl create configmap app-config --from-env-file=app.env

# Generate YAML
kubectl create configmap app-config --from-literal=KEY=value --dry-run=client -o yaml > configmap.yaml
```

---

## Secrets

### Create Secret
```bash
# Generic secret from literals
kubectl create secret generic db-secret --from-literal=username=admin --from-literal=password=secret123

# From file
kubectl create secret generic ssh-key --from-file=id_rsa=~/.ssh/id_rsa

# Docker registry secret
kubectl create secret docker-registry regcred \
  --docker-server=https://index.docker.io/v1/ \
  --docker-username=myuser \
  --docker-password=mypass \
  --docker-email=user@example.com

# TLS secret
kubectl create secret tls my-tls-secret --cert=cert.pem --key=key.pem

# Generate YAML
kubectl create secret generic db-secret --from-literal=password=secret --dry-run=client -o yaml > secret.yaml
```

---

## Jobs and CronJobs

### Create Job
```bash
# Basic job
kubectl create job test --image=busybox -- echo "Hello World"

# Job with completions
kubectl create job test --image=busybox -- echo "Hello" --dry-run=client -o yaml | \
  sed 's/completions: 1/completions: 3/' | kubectl apply -f -

# Generate YAML
kubectl create job test --image=busybox -- echo "Hello" --dry-run=client -o yaml > job.yaml
```

### Create CronJob
```bash
# Basic cronjob
kubectl create cronjob backup --image=busybox --schedule="0 2 * * *" -- echo "backup"

# Generate YAML
kubectl create cronjob backup --image=busybox --schedule="*/5 * * * *" -- /scripts/backup.sh --dry-run=client -o yaml > cronjob.yaml
```

#### Cron Schedule Examples
```bash
*/5 * * * *     # Every 5 minutes
0 * * * *       # Every hour
0 2 * * *       # Daily at 2am
0 2 * * 0       # Weekly on Sunday at 2am
0 0 1 * *       # Monthly on the 1st
```

---

## Namespaces

### Create Namespace
```bash
# Create
kubectl create namespace dev

# Generate YAML
kubectl create namespace dev --dry-run=client -o yaml > namespace.yaml
```

### Set Default Namespace
```bash
# Set context namespace
kubectl config set-context --current --namespace=dev

# Verify
kubectl config view --minify | grep namespace
```

---

## Resource Quotas and Limit Ranges

### Create ResourceQuota
```bash
kubectl create quota my-quota \
  --hard=cpu=10,memory=20G,pods=10,services=5 \
  --namespace=dev \
  --dry-run=client -o yaml > quota.yaml
```

---

## ServiceAccounts

### Create ServiceAccount
```bash
# Create
kubectl create serviceaccount my-sa

# Generate YAML
kubectl create serviceaccount my-sa --dry-run=client -o yaml > sa.yaml
```

---

## RBAC (Roles and RoleBindings)

### Create Role
```bash
# Create role
kubectl create role pod-reader \
  --verb=get,list,watch \
  --resource=pods \
  --dry-run=client -o yaml > role.yaml

# Create clusterrole
kubectl create clusterrole pod-reader \
  --verb=get,list,watch \
  --resource=pods \
  --dry-run=client -o yaml > clusterrole.yaml
```

### Create RoleBinding
```bash
# Bind role to user
kubectl create rolebinding pod-reader-binding \
  --role=pod-reader \
  --user=jane \
  --dry-run=client -o yaml > rolebinding.yaml

# Bind clusterrole to serviceaccount
kubectl create clusterrolebinding pod-reader-binding \
  --clusterrole=pod-reader \
  --serviceaccount=default:my-sa \
  --dry-run=client -o yaml > clusterrolebinding.yaml
```

---

## Network Policies

### Create NetworkPolicy
```bash
# NetworkPolicy can't be created imperatively!
# Use kubectl explain or reference docs:
kubectl explain networkpolicy.spec

# Template to copy:
cat <<EOF | kubectl apply -f -
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: deny-all
spec:
  podSelector: {}
  policyTypes:
  - Ingress
  - Egress
EOF
```

---

## Ingress

### Create Ingress
```bash
# Ingress can't be fully generated, but you can get a base:
kubectl create ingress my-ingress \
  --rule="example.com/path=service:8080" \
  --dry-run=client -o yaml > ingress.yaml

# Typical template:
cat <<EOF | kubectl apply -f -
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: my-ingress
spec:
  rules:
  - host: example.com
    http:
      paths:
      - path: /
        pathType: Prefix
        backend:
          service:
            name: web
            port:
              number: 80
EOF
```

---

## PersistentVolumeClaim

### Create PVC
```bash
# Can't create imperatively - use template:
cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: my-pvc
spec:
  accessModes:
  - ReadWriteOnce
  resources:
    requests:
      storage: 1Gi
EOF
```

---

## Quick Inspection Commands

### Fast Verification
```bash
# Get resources
kubectl get all
kubectl get all -n kafka
kubectl get pods -o wide
kubectl get pods --show-labels
kubectl get pods -l app=web

# Describe
kubectl describe pod nginx
kubectl describe svc web

# Logs
kubectl logs pod-name
kubectl logs pod-name -c container-name  # multi-container
kubectl logs -f pod-name  # follow
kubectl logs --tail=50 pod-name
kubectl logs --since=1h pod-name

# Execute
kubectl exec -it nginx -- /bin/bash
kubectl exec -it nginx -- env
kubectl exec -it nginx -c sidecar -- ls /data

# Port forward
kubectl port-forward pod/nginx 8080:80
kubectl port-forward svc/web 8080:80
```

---

## CKAD Exam Tips

### Speed Hacks
```bash
# 1. Set aliases
alias k=kubectl
alias kgp='kubectl get pods'
alias kgs='kubectl get svc'
alias kd='kubectl describe'
alias kl='kubectl logs'

# 2. Use short names
k get po          # pods
k get svc         # services
k get deploy      # deployments
k get rs          # replicasets
k get cm          # configmaps
k get ns          # namespaces
k get no          # nodes

# 3. Enable bash completion
source <(kubectl completion bash)
complete -F __start_kubectl k  # for alias

# 4. Use vim efficiently
:set paste        # paste mode
:set number       # line numbers
/searchterm       # search
:%s/old/new/g     # replace all
:wq               # save and quit
:q!               # quit without saving
```

### Common Patterns
```bash
# Create and edit in one go
kubectl run nginx --image=nginx --dry-run=client -o yaml | kubectl apply -f -

# Quick pod with command
kubectl run test --image=busybox --restart=Never --rm -it -- sh

# Quick debug pod
kubectl run debug --image=busybox --restart=Never --rm -it -- wget -O- http://service:80

# Copy from existing
kubectl get pod nginx -o yaml > new-pod.yaml
# Edit and change name, then apply

# Force delete stuck pod
kubectl delete pod nginx --grace-period=0 --force
```

### Resource Documentation in Exam
```bash
# Explain resources (exam allows this!)
kubectl explain pod.spec
kubectl explain deployment.spec.template.spec.containers
kubectl explain service.spec

# API resources
kubectl api-resources  # list all resource types
kubectl api-resources --namespaced=true
kubectl api-resources --namespaced=false
```

---

## Practice Exercises

Try creating these resources using ONLY imperative commands:

1. **Pod with ConfigMap**
   ```bash
   kubectl create configmap app-config --from-literal=ENV=prod
   kubectl run app --image=nginx --env="ENV=prod" --dry-run=client -o yaml > pod.yaml
   # Edit to use configMapRef, then apply
   ```

2. **Deployment with Secret**
   ```bash
   kubectl create secret generic db-creds --from-literal=password=secret
   kubectl create deployment app --image=nginx --dry-run=client -o yaml > deploy.yaml
   # Edit to mount secret as env variable
   ```

3. **Multi-container Pod**
   ```bash
   kubectl run app --image=nginx --dry-run=client -o yaml > pod.yaml
   # Edit to add sidecar container, then apply
   ```

4. **Service + Deployment**
   ```bash
   kubectl create deployment web --image=nginx --replicas=3
   kubectl expose deployment web --port=80
   kubectl get svc web
   ```

---

## For Kafka Exercises

Since Kafka uses CRDs (Custom Resource Definitions), you **can't generate them imperatively**:

```bash
# WON'T WORK:
kubectl create kafkatopic orders-topic  # Error: unknown resource type

# INSTEAD - Use templates or kubectl explain:
kubectl explain kafkatopic.spec
kubectl get kafkatopic test-topic -o yaml > my-topic.yaml
# Edit and change name, then apply
```

For standard K8s resources in Kafka exercises (Deployments, Services):
**Always use imperative commands first!**

---

## Summary: CKAD Workflow

```
1. Generate YAML:    kubectl create ... --dry-run=client -o yaml > file.yaml
2. Edit quickly:     vim file.yaml (or nano)
3. Apply:            kubectl apply -f file.yaml
4. Verify:           kubectl get/describe
5. Debug:            kubectl logs, kubectl exec
6. Fix:              kubectl edit, kubectl set
```

**Golden Rule**: If kubectl can create it imperatively, use that first!

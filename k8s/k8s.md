# RetentionCast Kubernetes Deployment

## Architecture Overview

This Kubernetes deployment replicates the Docker Compose setup with CDC (Change Data Capture) capabilities using Debezium, Kafka, and PostgreSQL.

```
┌─────────────────────────────────────────────────────────────────┐
│                     Kubernetes Cluster                          │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │              Namespace: retentioncast                     │   │
│  │                                                           │   │
│  │  ┌──────────────┐         ┌──────────────────────┐      │   │
│  │  │  PostgreSQL  │────────▶│  Debezium Connect    │      │   │
│  │  │ StatefulSet  │   CDC   │  (KafkaConnect CRD)  │      │   │
│  │  │              │         │                      │      │   │
│  │  │ Port: 5432   │         │  Port: 8083 (API)    │      │   │
│  │  │              │         │                      │      │   │
│  │  │ Volume: 10Gi │         │ Connector:           │      │   │
│  │  └──────────────┘         │ transactions-        │      │   │
│  │                           │ connector            │      │   │
│  │                           └──────────┬───────────┘      │   │
│  │                                      │                  │   │
│  │                                      ▼                  │   │
│  │                           ┌──────────────────────┐      │   │
│  │                           │   Kafka Cluster      │      │   │
│  │                           │  (Strimzi Kafka CRD) │      │   │
│  │                           │                      │      │   │
│  │                           │  Kafka: 1 replica    │      │   │
│  │                           │  Port: 9092          │      │   │
│  │                           │  Volume: 20Gi        │      │   │
│  │                           │                      │      │   │
│  │                           │  Zookeeper: 1 replica│      │   │
│  │                           │  Port: 2181          │      │   │
│  │                           │  Volume: 5Gi         │      │   │
│  │                           └──────────┬───────────┘      │   │
│  │                                      │                  │   │
│  │                                      ▼                  │   │
│  │                           ┌──────────────────────┐      │   │
│  │                           │     Kafka UI         │      │   │
│  │                           │   (Deployment)       │      │   │
│  │                           │                      │      │   │
│  │                           │  Port: 8080 (HTTP)   │      │   │
│  │                           │  NodePort: 30080     │      │   │
│  │                           └──────────────────────┘      │   │
│  │                                                          │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

## Components

### 1. PostgreSQL
- **Type**: StatefulSet (1 replica)
- **Image**: `quay.io/debezium/example-postgres:latest`
- **Purpose**: Source database with Debezium-enabled logical replication
- **Storage**: 10Gi PersistentVolumeClaim
- **Port**: 5432 (internal only)
- **Credentials**: Stored in `postgres-credentials` Secret

### 2. RetentionCast Consumer
- **Type**: Deployment (1 replica)
- **Image**: `retentioncast:latest` (built from `apps/retentioncast/`)
- **Purpose**: Consumes transaction events from Kafka and calculates RFM metrics
- **Configuration**: Environment variables from `shared-config` and `retentioncast-config` ConfigMaps
- **Dependencies**: PostgreSQL, Kafka cluster
- **Note**: This is a custom application - see `apps/retentioncast/` for source code

### 3. Simulated Shop
- **Type**: Job (manual execution)
- **Image**: `simulated-shop:latest` (built from `apps/simulated-shop/`)
- **Purpose**: Generates test transaction data for CDC pipeline testing
- **Configuration**: Environment variables from `shared-config` and `simulated-shop-config` ConfigMaps
- **Note**: Run manually to seed test data - see deployment section below

### 4. Kafka Cluster (via Strimzi)
- **Type**: Custom Resource (Kafka CRD)
- **Version**: 3.3.2
- **Kafka Replicas**: 1
- **Zookeeper Replicas**: 1
- **Kafka Storage**: 20Gi per broker
- **Zookeeper Storage**: 5Gi
- **Listeners**:
  - `plain`: Port 9092 (internal, no TLS)
  - `internal`: Port 29092 (internal, no TLS)
- **Configuration**: Single replica setup suitable for development

### 5. Debezium Connect (via Strimzi)
- **Type**: Custom Resource (KafkaConnect CRD)
- **Image**: `quay.io/debezium/connect:latest`
- **Purpose**: CDC connector to capture PostgreSQL changes
- **API Port**: 8083 (NodePort 30083 in dev)
- **Bootstrap Server**: `transactions-cluster-kafka-bootstrap:9092`
- **Connector**: `transactions-connector` (KafkaConnector CRD)
  - Captures changes from `public.transactions` table
  - Uses `pgoutput` plugin
  - Publishes to topics with prefix `transactions-postgres`

### 6. Kafka UI
- **Type**: Deployment (1 replica)
- **Image**: `provectuslabs/kafka-ui:latest`
- **Purpose**: Web UI for monitoring Kafka topics, consumers, and connectors
- **Port**: 8080 (NodePort 30080 in dev)
- **Features**: Connects to both Kafka cluster and Debezium Connect API

## Prerequisites

### 1. Kubernetes Cluster
For local development, use Minikube or Kind:

```bash
# Minikube
minikube start --cpus=4 --memory=8192 --disk-size=40g

# Or Kind
kind create cluster --config - <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
  extraMounts:
  - hostPath: /tmp/k8s-data
    containerPath: /data
EOF
```

### 2. Install Strimzi Operator

Strimzi is required to manage Kafka, Zookeeper, and Debezium Connect using Kubernetes-native CRDs.

```bash
# Install Strimzi operator in its own namespace
kubectl create namespace kafka
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka

# Configure operator to watch all namespaces (required for RetentionCast)
kubectl set env deployment/strimzi-cluster-operator -n kafka STRIMZI_NAMESPACE=*

# Wait for operator to be ready
kubectl wait --for=condition=ready pod -l name=strimzi-cluster-operator -n kafka --timeout=300s
```

**Verify installation:**
```bash
kubectl get pods -n kafka
# Should show strimzi-cluster-operator-xxxxx Running
```

### 3. Storage Class (for Minikube/Kind)

Check if a default StorageClass exists:
```bash
kubectl get storageclass
```

For Minikube, `standard` StorageClass should be available by default.
For Kind, you may need to install a local-path provisioner:

```bash
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml
kubectl patch storageclass local-path -p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
```

## Building Docker Images

Before deploying to Kubernetes, you need to build the Docker images for the custom applications.

### Build RetentionCast Consumer

```bash
# From project root
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .

# For Minikube, load into Minikube's Docker daemon
minikube image load retentioncast:latest
```

### Build Simulated Shop

```bash
# From project root
docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .

# For Minikube, load into Minikube's Docker daemon
minikube image load simulated-shop:latest
```

**Note**: The Dockerfiles require building from the project root because they need access to `apps/shared/`.

## Deployment

### Deploy Development Environment

The deployment process is unified through the Makefile, which handles both Kafka cluster and application resources:

```bash
# Navigate to project root
cd /media/hurl/Core/Dropbox/areas/code-portfolio/RetentionCast

# Deploy everything (Kafka cluster + application resources)
make deploy

# This command does the following:
# 1. Deploys Kafka cluster and nodepool to 'kafka' namespace
# 2. Waits for Kafka to be ready
# 3. Deploys application resources (Postgres, Debezium, RetentionCast, Kafka UI)
# 4. Waits for RetentionCast deployment to be ready
```

**Alternative: Manual deployment**
```bash
# Deploy Kafka cluster first
kubectl apply -f k8s/base/kafka/nodepool.yaml
kubectl apply -f k8s/base/kafka/kafka.yaml
kubectl wait --for=condition=Ready kafka/transactions-cluster -n kafka --timeout=300s

# Then deploy application resources
kubectl apply -k k8s/overlays/dev
```

### Monitor Deployment Progress

```bash
# View all resources (Kafka + apps)
make status

# Watch all resources in both namespaces
kubectl get all -n retentioncast -w

# Check pod status in retentioncast namespace
kubectl get pods -n retentioncast

# Check Kafka cluster resources
kubectl get kafka,kafkanodepool -n kafka

# Check Strimzi-managed resources across namespaces
kubectl get kafkaconnect,kafkaconnector -n retentioncast
```

**Expected pod list:**
```
NAME                                           READY   STATUS      RESTARTS
postgres-0                                     1/1     Running     0
transactions-cluster-kafka-0                   1/1     Running     0
transactions-cluster-zookeeper-0               1/1     Running     0
transactions-cluster-entity-operator-xxx       2/2     Running     0
debezium-connect-connect-xxx                   1/1     Running     0
kafka-ui-xxx                                   1/1     Running     0
retentioncast-xxx                              1/1     Running     0
simulated-shop-xxx                             0/1     Completed   0  (if run)
```

### Deployment Order & Timing

Due to dependencies, resources come up in this order:

1. **PostgreSQL** (~30-60 seconds)
   - StatefulSet creates PVC and pod
   - Wait for readiness probe

2. **Kafka & Zookeeper** (~2-4 minutes)
   - Strimzi operator creates StatefulSets
   - Zookeeper starts first, then Kafka
   - Entity operator starts after Kafka is ready

3. **Debezium Connect** (~1-2 minutes)
   - Waits for Kafka bootstrap server
   - Downloads connector plugins
   - Starts REST API server

4. **Kafka Connector** (~30 seconds)
   - Strimzi operator validates configuration
   - Connector starts initial snapshot of `public.transactions`

5. **Kafka UI** (~30 seconds)
   - Starts immediately, no dependencies

6. **RetentionCast Consumer** (~15-30 seconds)
   - Starts after Kafka is available
   - Subscribes to transaction topic
   - Ready to process events

7. **Simulated Shop** (manual - not auto-deployed)
   - Run manually to seed test data
   - Runs to completion then pod status becomes "Completed"

**Total deployment time**: ~4-7 minutes for full stack to be ready

### Verify CDC Pipeline

```bash
# Check PostgreSQL is ready
kubectl exec -it postgres-0 -n retentioncast -- psql -U postgres -c "SELECT 1"

# Check Kafka topics (should see debezium internal topics)
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Check Debezium connector status
kubectl get kafkaconnector transactions-connector -n retentioncast -o jsonpath='{.status.connectorStatus}'

# Should show:
# {"connector":{"state":"RUNNING",...},"tasks":[{"state":"RUNNING",...}]}
```

## Accessing Services

### Kafka UI (Development)

**Local (Minikube/Kind):**
```bash
# Get Minikube IP
minikube ip
# Access at: http://<minikube-ip>:30080

# Or use port-forwarding
kubectl port-forward -n retentioncast svc/kafka-ui 8080:8080
# Access at: http://localhost:8080
```

**Features available:**
- View Kafka topics and messages
- Monitor consumer groups
- View Debezium connector status
- Browse schema registry (if configured)

### Debezium Connect API (Development)

**Local (Minikube/Kind):**
```bash
# Get Minikube IP
minikube ip
# API at: http://<minikube-ip>:30083

# Or use port-forwarding
kubectl port-forward -n retentioncast svc/debezium-connect-connect-api 8083:8083
# API at: http://localhost:8083
```

**Useful API endpoints:**
```bash
# List connectors
curl http://localhost:8083/connectors

# Get connector status
curl http://localhost:8083/connectors/transactions-connector/status

# Get connector config
curl http://localhost:8083/connectors/transactions-connector/config
```

### PostgreSQL (Internal only)

```bash
# Port-forward to access locally
kubectl port-forward -n retentioncast svc/postgres 5432:5432

# Connect with psql
psql -h localhost -U postgres -d postgres
# Password: postgres
```

### Kafka (Internal only)

```bash
# Exec into Kafka pod to run Kafka commands
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- bash

# Inside pod:
# List topics
bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Consume from a topic
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic transactions-postgres.public.transactions --from-beginning
```

## Testing the CDC Pipeline

### Option 1: Use Simulated Shop (Recommended)

The simulated shop generates realistic test data automatically:

```bash
# Run the simulation job
kubectl create -f k8s/base/simulated-shop/job.yaml

# Watch the job progress
kubectl logs -f -n retentioncast -l app.kubernetes.io/name=simulated-shop

# Check job status
kubectl get jobs -n retentioncast
```

The simulator will:
- Generate transactions for 1000 users over 30 days
- Insert transactions into PostgreSQL at realistic intervals
- Trigger Debezium CDC → Kafka → RetentionCast consumer pipeline

**Customize simulation parameters:**
```bash
# Edit the ConfigMap
kubectl edit configmap simulated-shop-config -n retentioncast

# Available parameters:
# SIM_N_USERS: Number of users (default: 1000)
# SIM_START_DATE_DAYS_AGO: Start of simulation period (default: 30)
# SIM_END_DATE_DAYS_AGO: End of simulation period (default: 0)
# SIM_CHURN_PROBABILITY: Daily churn rate (default: 0.05)
# SIM_MIN_DELAY: Minimum delay between transactions in seconds (default: 0.01)
# SIM_MAX_DELAY: Maximum delay between transactions in seconds (default: 0.1)

# Delete old job and create new one
kubectl delete job simulated-shop -n retentioncast
kubectl create -f k8s/base/simulated-shop/job.yaml
```

### Option 2: Manual Data Insertion

For quick testing, insert data manually:

```bash
# Port-forward PostgreSQL
kubectl port-forward -n retentioncast svc/postgres 5432:5432 &

# Create test table (if not exists)
psql -h localhost -U postgres -d postgres -c "
CREATE TABLE IF NOT EXISTS public.transactions (
  id SERIAL PRIMARY KEY,
  user_id INTEGER NOT NULL,
  amount DECIMAL(10,2) NOT NULL,
  timestamp TIMESTAMP DEFAULT NOW()
);"

# Insert test data
psql -h localhost -U postgres -d postgres -c "
INSERT INTO public.transactions (user_id, amount, timestamp)
VALUES
  (1, 99.99, NOW()),
  (2, 149.50, NOW()),
  (3, 25.00, NOW());"
```

### 2. Verify in Kafka

```bash
# Check that topic was created
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep transactions

# Consume messages from topic
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- \
  bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic transactions-postgres.public.transactions --from-beginning
```

**Expected output:** JSON records with transaction data

### 3. Check RetentionCast Consumer

```bash
# View consumer logs
kubectl logs -f -n retentioncast -l app.kubernetes.io/name=retentioncast

# You should see logs like:
# "Updated RFM metrics for user 1: target_date=2025-12-09 14:23:00"
```

### 4. Verify RFM Metrics

```bash
# Port-forward PostgreSQL
kubectl port-forward -n retentioncast svc/postgres 5432:5432 &

# Query RFM table
psql -h localhost -U postgres -d postgres -c "
SELECT
  user_id,
  frequency,
  total_order_value,
  avg_order_value,
  retention_campaign_target_date
FROM rfm
ORDER BY user_id
LIMIT 10;"
```

### 5. View in Kafka UI

1. Open Kafka UI at http://localhost:8080 (or NodePort)
2. Navigate to Topics → `transactions-postgres.public.transactions`
3. View messages in the topic
4. Check Kafka Connect → Connectors → `transactions-connector` status

## Configuration

### Secrets Management

Sensitive credentials are stored in Kubernetes Secrets:

**PostgreSQL credentials** (`postgres-credentials`):
```yaml
username: postgres
password: postgres
database: postgres
```

**Debezium credentials** (`debezium-postgres-credentials`):
```yaml
username: postgres
password: postgres
```

**To update credentials:**
```bash
# Edit secret
kubectl edit secret postgres-credentials -n retentioncast

# Or recreate from file
kubectl delete secret postgres-credentials -n retentioncast
kubectl create secret generic postgres-credentials -n retentioncast \
  --from-literal=username=newuser \
  --from-literal=password=newpassword \
  --from-literal=database=postgres

# Restart dependent pods
kubectl rollout restart statefulset/postgres -n retentioncast
kubectl rollout restart kafkaconnect/debezium-connect -n retentioncast
```

### Kustomize Overlays

The project uses Kustomize for environment-specific configurations:

```
k8s/
├── base/           # Base configuration (environment-agnostic)
└── overlays/
    └── dev/        # Development overrides (NodePort services, minimal resources)
```

**To add a production overlay:**

```bash
mkdir -p k8s/overlays/prod
cat > k8s/overlays/prod/kustomization.yaml <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization

bases:
  - ../../base

namespace: retentioncast

commonLabels:
  environment: prod

# Patches for production
patchesStrategicMerge:
  - kafka-replicas.yaml
  - resource-limits.yaml

# Use specific image versions
images:
  - name: provectuslabs/kafka-ui
    newTag: v0.7.1
  - name: quay.io/debezium/connect
    newTag: 2.5
EOF
```

## Troubleshooting

### Pods not starting

**Check events:**
```bash
kubectl get events -n retentioncast --sort-by='.lastTimestamp'
```

**Common issues:**
- **PVC not binding**: Check StorageClass exists and is default
  ```bash
  kubectl get pvc -n retentioncast
  kubectl describe pvc <pvc-name> -n retentioncast
  ```
- **ImagePullBackOff**: Check image names and registry access
  ```bash
  kubectl describe pod <pod-name> -n retentioncast
  ```

### Strimzi Operator not creating resources

**Check operator logs:**
```bash
kubectl logs -n kafka -l name=strimzi-cluster-operator --tail=100
```

**Common issues:**
- Operator not installed: Re-run Strimzi installation
- CRD version mismatch: Ensure Strimzi version supports `v1beta2` CRDs
- Namespace mismatch: Operator must watch the `retentioncast` namespace or all namespaces

### Debezium connector failing

**Check connector status:**
```bash
kubectl get kafkaconnector transactions-connector -n retentioncast -o yaml
```

**View connector logs:**
```bash
kubectl logs -n retentioncast -l strimzi.io/cluster=debezium-connect --tail=100
```

**Common issues:**
- **Database connection failed**: Verify PostgreSQL is running and credentials are correct
  ```bash
  kubectl exec -it postgres-0 -n retentioncast -- psql -U postgres -c "\l"
  ```
- **Replication slot already exists**: Drop the slot manually
  ```bash
  kubectl exec -it postgres-0 -n retentioncast -- psql -U postgres -c \
    "SELECT pg_drop_replication_slot('transactions_slot');"
  ```
- **Table not found**: Ensure `public.transactions` table exists in PostgreSQL

### Kafka topics not created

**List topics:**
```bash
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

**If no topics exist:**
- Connector might not be running yet (check connector status)
- No data changes in PostgreSQL to capture
- Connector in snapshot mode but table is empty

### Port-forwarding issues

If `kubectl port-forward` fails or times out:

**Check pod is running:**
```bash
kubectl get pods -n retentioncast
```

**Use a different local port:**
```bash
kubectl port-forward -n retentioncast svc/kafka-ui 8081:8080
```

**For Minikube, use NodePort directly:**
```bash
minikube service kafka-ui -n retentioncast --url
```

### Performance issues

For local development clusters with limited resources:

**Reduce resource requests:**
Edit `k8s/overlays/dev/kustomization.yaml` and add resource patches:

```yaml
patchesJson6902:
  - target:
      version: v1
      kind: StatefulSet
      name: postgres
    patch: |-
      - op: replace
        path: /spec/template/spec/containers/0/resources/requests/memory
        value: "128Mi"
```

**Monitor resource usage:**
```bash
kubectl top nodes
kubectl top pods -n retentioncast
```

## Migration Notes from Docker Compose

### Key Differences

| Aspect | Docker Compose | Kubernetes |
|--------|----------------|------------|
| **Orchestration** | Single host, docker-compose up | Distributed, kubectl apply |
| **Networking** | Bridge network, container names | Services, DNS, ClusterIP |
| **Storage** | Host bind mounts | PersistentVolumeClaims |
| **Configuration** | Environment variables | ConfigMaps, Secrets, CRDs |
| **Service Discovery** | Container name (e.g., `postgres`) | Service DNS (e.g., `postgres.retentioncast.svc.cluster.local`) |
| **Scaling** | Manual (docker-compose scale) | Declarative (replicas in spec) |

### Environment Variable Mapping

**Docker Compose → Kubernetes:**

| Service | Docker Compose Env | Kubernetes Equivalent |
|---------|-------------------|----------------------|
| PostgreSQL | `POSTGRES_USER=postgres` | `secretKeyRef: postgres-credentials.username` |
| Kafka | `KAFKA_ADVERTISED_LISTENERS` | Strimzi Kafka CRD `listeners` spec |
| Zookeeper | `ZOOKEEPER_CLIENT_PORT` | Managed by Strimzi (auto-configured) |
| Debezium | `BOOTSTRAP_SERVERS` | KafkaConnect CRD `bootstrapServers` |
| Kafka UI | `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS` | Deployment env var (service DNS) |

### Networking Changes

**Docker Compose service names:**
- `postgres:5432` → `postgres.retentioncast.svc.cluster.local:5432` (or just `postgres`)
- `kafka:29092` → `transactions-cluster-kafka-bootstrap:9092`
- `zookeeper:2181` → Managed internally by Strimzi
- `debezium:8083` → `debezium-connect-connect-api:8083`

### Volume Mapping

**Docker Compose:**
```yaml
volumes:
  - ./postgres-data:/var/lib/postgresql/data
```

**Kubernetes:**
```yaml
volumeClaimTemplates:
  - metadata:
      name: postgres-data
    spec:
      accessModes: ["ReadWriteOnce"]
      resources:
        requests:
          storage: 10Gi
```

Data is stored in a PersistentVolume managed by the cluster's StorageClass, not on the host filesystem.

### Debezium Connector Configuration

**Docker Compose approach:**
- Connector defined in `debezium-connector.json`
- Manually POST to Debezium REST API after services start

**Kubernetes approach:**
- Connector defined as `KafkaConnector` CRD
- Strimzi operator automatically applies to Debezium Connect
- Declarative, version-controlled, no manual API calls

## Cleanup

### Delete all resources

```bash
# Delete everything using Makefile (recommended)
make clean

# Or delete manually
kubectl delete -k k8s/base/
kubectl delete -f k8s/base/kafka/kafka.yaml
kubectl delete -f k8s/base/kafka/nodepool.yaml

# Or delete namespaces (removes everything)
kubectl delete namespace retentioncast
kubectl delete namespace kafka
```

### Delete PersistentVolumeClaims

PVCs are not automatically deleted when you delete the namespace:

```bash
# List PVCs
kubectl get pvc -n retentioncast

# Delete manually
kubectl delete pvc -n retentioncast --all
```

### Uninstall Strimzi (optional)

```bash
kubectl delete -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
kubectl delete namespace kafka
```

## Production Considerations

When moving to production, consider:

1. **High Availability**:
   - Increase Kafka replicas to 3
   - Increase Zookeeper replicas to 3 or 5
   - Use multiple Debezium Connect instances
   - Configure topic replication factor > 1

2. **Security**:
   - Enable TLS for Kafka listeners
   - Use mTLS for inter-broker communication
   - Rotate secrets regularly
   - Use RBAC and network policies
   - Consider HashiCorp Vault for secret management

3. **Monitoring**:
   - Deploy Prometheus and Grafana
   - Use Strimzi metrics and dashboards
   - Configure alerts for connector failures
   - Monitor replication lag

4. **Backup & Disaster Recovery**:
   - Schedule VolumeSnapshots for PostgreSQL
   - Use Kafka MirrorMaker for topic replication
   - Test restore procedures
   - Document recovery runbooks

5. **Performance**:
   - Tune JVM heap sizes based on actual usage
   - Use faster StorageClasses (SSD-backed)
   - Configure Kafka retention policies
   - Monitor and tune connector batch sizes

6. **Upgrades**:
   - Test Strimzi operator upgrades in staging
   - Use rolling updates for zero-downtime
   - Pin image versions (don't use `latest`)
   - Review Debezium release notes for breaking changes

## Useful Commands Reference

```bash
# View all resources
kubectl get all -n retentioncast

# View Strimzi custom resources
kubectl get kafka,kafkaconnect,kafkaconnector -n retentioncast

# Describe a resource
kubectl describe kafkaconnector transactions-connector -n retentioncast

# View logs
kubectl logs -f <pod-name> -n retentioncast
kubectl logs -f -l app.kubernetes.io/name=kafka-ui -n retentioncast

# Execute commands in pods
kubectl exec -it postgres-0 -n retentioncast -- bash
kubectl exec -it transactions-cluster-kafka-0 -n retentioncast -- bash

# Port forwarding
kubectl port-forward -n retentioncast svc/kafka-ui 8080:8080
kubectl port-forward -n retentioncast svc/postgres 5432:5432

# Scale deployments
kubectl scale deployment kafka-ui -n retentioncast --replicas=2

# Edit resources live
kubectl edit kafkaconnector transactions-connector -n retentioncast

# Restart resources
kubectl rollout restart statefulset/postgres -n retentioncast
kubectl rollout restart deployment/kafka-ui -n retentioncast

# Delete specific resource
kubectl delete kafkaconnector transactions-connector -n retentioncast
```

## References

- [Strimzi Documentation](https://strimzi.io/documentation/)
- [Debezium Kubernetes Guide](https://debezium.io/documentation/reference/stable/operations/kubernetes.html)
- [Kafka Connect Documentation](https://kafka.apache.org/documentation/#connect)
- [Kustomize Documentation](https://kustomize.io/)
- [PostgreSQL Logical Replication](https://www.postgresql.org/docs/current/logical-replication.html)

---

**Document Version**: 1.0
**Last Updated**: 2025-11-09
**Kubernetes Version**: 1.28+
**Strimzi Version**: 0.38+

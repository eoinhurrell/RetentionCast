# RetentionCast Applications

This directory contains the microservices that make up the RetentionCast system.

## Structure

```
apps/
├── shared/                 # Shared library (retentioncast-models)
│   ├── pyproject.toml
│   └── retentioncast_models/
│       ├── database.py         # SQLAlchemy models
│       └── rfm_calculator.py   # BG/NBD calculations
├── retentioncast/          # RFM consumer service
│   ├── Dockerfile
│   ├── pyproject.toml
│   └── retentioncast/
│       ├── consumer.py         # Kafka consumer
│       └── config.py           # Configuration
└── simulated-shop/         # Transaction simulator
    ├── Dockerfile
    ├── pyproject.toml
    └── simulated_shop/
        ├── simulator.py        # Data generator
        └── config.py           # Configuration
```

## Projects

### 1. Shared Library (`shared/`)

Common database models and RFM calculation logic used by both services.

**Package**: `retentioncast-models`

**Contents**:
- `database.py`: SQLAlchemy models for `Transaction` and `RFM` tables
- `rfm_calculator.py`: BG/NBD probability calculations for customer lifetime value

**Dependencies**:
- sqlalchemy
- numpy
- scipy
- psycopg2-binary

### 2. RetentionCast Consumer (`retentioncast/`)

Kafka consumer that processes transaction events and calculates RFM (Recency, Frequency, Monetary) metrics.

**Package**: `retentioncast`

**What it does**:
1. Subscribes to Kafka topic `transactions-postgres.public.transactions`
2. Consumes transaction events from Debezium CDC
3. Calculates RFM metrics for each customer
4. Predicts retention campaign target dates using BG/NBD model
5. Writes metrics to PostgreSQL `rfm` table

**Configuration** (via environment variables):
- `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`: Database connection
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address
- `KAFKA_GROUP_ID`: Consumer group ID
- `KAFKA_TOPIC`: Topic to consume from
- `MODEL_R`, `MODEL_ALPHA`, `MODEL_A`, `MODEL_B`, `MODEL_BETA`: BG/NBD model parameters

### 3. Simulated Shop (`simulated-shop/`)

Transaction data generator for testing the CDC pipeline.

**Package**: `simulated-shop`

**What it does**:
1. Simulates customer purchase behavior over a time period
2. Generates realistic transaction amounts using log-normal distributions
3. Simulates customer churn
4. Inserts transactions directly into PostgreSQL
5. Triggers the CDC pipeline (Postgres → Debezium → Kafka → RetentionCast)

**Configuration** (via environment variables):
- `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`: Database connection
- `SIM_N_USERS`: Number of simulated users (default: 1000)
- `SIM_START_DATE_DAYS_AGO`: Start of simulation period (default: 30)
- `SIM_END_DATE_DAYS_AGO`: End of simulation period (default: 0)
- `SIM_CHURN_PROBABILITY`: Daily churn rate (default: 0.05)
- `SIM_MIN_DELAY`: Minimum delay between transactions in seconds (default: 0.01)
- `SIM_MAX_DELAY`: Maximum delay between transactions in seconds (default: 0.1)

## Local Development

### Prerequisites

- Python 3.11+
- [uv](https://github.com/astral-sh/uv) (recommended) or pip
- PostgreSQL running locally or via Docker
- Kafka running locally or via Docker Compose

### Setup with uv (Recommended)

```bash
# Install uv if not already installed
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install shared library
cd apps/shared
uv pip install -e .

# Install retentioncast consumer
cd ../retentioncast
uv pip install -e .

# Install simulated-shop
cd ../simulated-shop
uv pip install -e .
```

### Setup with pip

```bash
# Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Install shared library
cd apps/shared
pip install -e .

# Install retentioncast consumer
cd ../retentioncast
pip install -e .

# Install simulated-shop
cd ../simulated-shop
pip install -e .
```

### Running Locally

#### 1. Start Infrastructure

```bash
# From project root
docker-compose up -d

# Wait for services to be ready
docker-compose ps
```

#### 2. Run Simulated Shop

```bash
cd apps/simulated-shop

# Run with default settings
python -m simulated_shop.simulator

# Or with custom environment variables
SIM_N_USERS=100 SIM_START_DATE_DAYS_AGO=7 python -m simulated_shop.simulator
```

#### 3. Run RetentionCast Consumer

```bash
cd apps/retentioncast

# Run the consumer
python -m retentioncast.consumer

# You should see logs showing RFM metrics being calculated
```

#### 4. Verify Results

```bash
# Connect to PostgreSQL
psql -h localhost -U postgres -d postgres

# Query RFM metrics
SELECT user_id, frequency, total_order_value, retention_campaign_target_date
FROM rfm
ORDER BY total_order_value DESC
LIMIT 10;
```

## Building Docker Images

Docker images must be built from the **project root** because they need access to `apps/shared/`.

### Build RetentionCast Consumer

```bash
# From project root
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .
```

### Build Simulated Shop

```bash
# From project root
docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .
```

### For Minikube

```bash
# Build and load into Minikube
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .
minikube image load retentioncast:latest

docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .
minikube image load simulated-shop:latest
```

## Kubernetes Deployment

See the main [k8s/k8s.md](../k8s/k8s.md) documentation for complete Kubernetes deployment instructions.

**Quick summary**:

1. Build Docker images (see above)
2. Deploy infrastructure: `kubectl apply -k k8s/overlays/dev`
3. Run simulation: `kubectl create -f k8s/base/simulated-shop/job.yaml`
4. Monitor consumer: `kubectl logs -f -n retentioncast -l app.kubernetes.io/name=retentioncast`

## Development Workflow

### Making Changes to Shared Library

```bash
cd apps/shared

# Edit code
vim retentioncast_models/database.py

# The changes are immediately available to retentioncast and simulated-shop
# because they're installed with -e (editable mode)
```

### Making Changes to RetentionCast Consumer

```bash
cd apps/retentioncast

# Edit code
vim retentioncast/consumer.py

# Run locally to test
python -m retentioncast.consumer

# Build new Docker image
cd ../..  # Back to project root
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .

# Deploy to Kubernetes
kubectl rollout restart deployment/retentioncast -n retentioncast
```

### Making Changes to Simulated Shop

```bash
cd apps/simulated-shop

# Edit code
vim simulated_shop/simulator.py

# Run locally to test
python -m simulated_shop.simulator

# Build new Docker image
cd ../..  # Back to project root
docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .

# Deploy to Kubernetes
kubectl delete job simulated-shop -n retentioncast
kubectl create -f k8s/base/simulated-shop/job.yaml
```

## Testing

### Unit Tests (TODO)

```bash
# Install test dependencies
cd apps/shared
uv pip install pytest pytest-cov

# Run tests
pytest tests/
```

### Integration Tests

The simulated-shop serves as an integration test:

```bash
# 1. Start all infrastructure
docker-compose up -d

# 2. Run simulator
cd apps/simulated-shop
python -m simulated_shop.simulator

# 3. Run consumer
cd ../retentioncast
python -m retentioncast.consumer

# 4. Verify RFM metrics in database
psql -h localhost -U postgres -d postgres -c "SELECT COUNT(*) FROM rfm;"
```

## Troubleshooting

### Import Errors

**Error**: `ModuleNotFoundError: No module named 'retentioncast_models'`

**Solution**: Install the shared library in editable mode:
```bash
cd apps/shared
uv pip install -e .
```

### Database Connection Errors

**Error**: `could not connect to server: Connection refused`

**Solution**: Ensure PostgreSQL is running and accessible:
```bash
# For Docker Compose
docker-compose ps

# For Kubernetes
kubectl get pods -n retentioncast
kubectl port-forward -n retentioncast svc/postgres 5432:5432
```

### Kafka Connection Errors

**Error**: `KafkaError: Broker: Not available`

**Solution**: Ensure Kafka is running and accessible:
```bash
# For Docker Compose
docker-compose ps

# For Kubernetes
kubectl get kafka -n retentioncast
```

### Docker Build Errors

**Error**: `COPY failed: file not found`

**Solution**: Build from project root, not from apps/ subdirectories:
```bash
# Wrong:
cd apps/retentioncast
docker build -t retentioncast .

# Correct:
cd /path/to/RetentionCast  # Project root
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .
```

## Architecture Decisions

### Why Shared Library?

- **Code Reuse**: Both consumer and simulator use the same database models
- **Consistency**: Single source of truth for RFM calculations
- **Maintainability**: Changes to models propagate to all services
- **Type Safety**: Shared models prevent schema drift

### Why Separate Projects?

- **Deployment Independence**: Consumer runs continuously, simulator runs on-demand
- **Scaling**: Consumer can be scaled horizontally, simulator is a Job
- **Resource Requirements**: Different memory/CPU needs
- **Development**: Teams can work independently

### Why BG/NBD Model?

The BG/NBD (Beta-Geometric/Negative Binomial Distribution) model predicts:
- **Customer Lifetime Value**: Expected future purchases
- **Probability Alive**: Likelihood customer is still active
- **Retention Timing**: Optimal time to send retention campaigns

## References

- [BG/NBD Model Paper](http://www.brucehardie.com/papers/018/fader_et_al_mksc_05.pdf)
- [SQLAlchemy Documentation](https://docs.sqlalchemy.org/)
- [Confluent Kafka Python](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [uv Documentation](https://github.com/astral-sh/uv)

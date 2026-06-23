# RetentionCast - Real-time E-commerce Analytics using Change Data Capture

[![Maintenance](https://img.shields.io/badge/Maintained%3F-yes-green.svg)](https://GitHub.com/Naereen/StrapDown.js/graphs/commit-activity)
[![made-with-python](https://img.shields.io/badge/Made%20with-Python-1f425f.svg)](https://www.python.org/)
[![GitHub latest commit](https://badgen.net/github/last-commit/eoinhurrell/retentioncast)](https://GitHub.com/eoinhurrell/retentioncast/commit/)
[![GPLv3 license](https://img.shields.io/badge/License-GPLv3-blue.svg)](http://perso.crans.org/besson/LICENSE.html)

Built using: Python, Postgres, Kafka, Debezium

Read the [blog post](https://www.eoinhurrell.com/posts/20250221-retentioncast/) about RetentionCast.

RetentionCast is a scalable, performant streaming, real-time analytics architecture intended to provide up-to-date predictions on when a customer is likely to be at-risk of churning based on their activity.

I was a big fan of [lifetimes](https://github.com/CamDavidsonPilon/lifetimes), before it was archived. [PyMC-Marketing](https://github.com/pymc-labs/pymc-marketing) has incorporated its functionality, but this project was in part an excuse to go deeper on the basic workings of the library, as I reimplement from scratch some of the algorithms it uses.

## Architecture

```mermaid
architecture-beta
    group api(cloud)[Ecommerce Simulation]

    service db(database)[Database] in api
    service simulator(disk)[Simulator] in api
    service consumer(disk)[Consumer] in api
    service debezium(server)[Debezium Connect] in api
    service kafka(server)[Kafka Topic] in api

    simulator:R --> L:db
    db:R --> L:debezium
    debezium:T --> B:kafka
    consumer:R -- L:kafka
    consumer:B --> T:db
```

This project uses Debezium to implement a Change Data Capture model. The idea is that as web shop activity happens it causes transactions to be inserted into the database. Those changes are then streamed into a Kafka topic by Debezium, and the consumer can operate on each individual change (in this case to calculate and update a table used to calculate churn likelihood)

The Simulator generates sales transactions to insert into the database. It's a simple script that creates random transactions and randomly causes the user who purchased to maybe churn.

The Consumer reads sale transactions from Kafka and either creates a new entry in the analytics table (Recency, Frequency & Monetary Value) table for that user or updates their entry. This table is used to calculate churn for users, and the store overall.

Survival analysis for churn can be done using SQL, as detailed [here](https://www.crosstab.io/articles/sql-survival-curves/)

### Analytics table schema

- `first_purchase_date`: When the customer first converted
- `last_purchase_date`: When the customer made their most recent purchase
- `frequency`: Number of repeat purchases
- `total_order_value`
- `avg_order_value`
- `retention_campaign_target_date`: Updated byt the consumer.py, the date when the user's alive probability drops below 70%


### Advantages of this approach

- A scalable, performant real-time architecture
- An approach to churn that is very flexible and derived from customer activity, but can support business-led churn definitions (i.e. "if we haven't seen someone in 30/60/90 days we count them as churned") as well.

### Disadvantages of this approach

- More difficult and time-consuming to manage than a batch architecture, a trade-off that only makes sense at a significant scale and if this service is a significant focus for the business.
- Potentially more difficult to debug and fix errors in production
- [Real-time is a seductive concept but should be carefully applied](https://mcfunley.com/whom-the-gods-would-destroy-they-first-give-real-time-analytics)

## Progress

- TODO: documentation
- TODO: frontend
- TODO: Performance benchmarks

## Quick Start (Kubernetes)

### Prerequisites

1. **Install Minikube**
   ```bash
   # See: https://minikube.sigs.k8s.io/docs/start/
   ```

2. **Install Strimzi Operator** (manages Kafka)
   ```bash
   kubectl create -f 'https://strimzi.io/install/latest?namespace=retentioncast' -n retentioncast
   kubectl wait --for=condition=ready pod -l name=strimzi-cluster-operator -n retentioncast --timeout=300s
   ```

### Run RetentionCast

```bash
# Start Minikube cluster
make start

# Build container images
make build

# Deploy all services (everything in retentioncast namespace)
make deploy

# Check status
make status
```

### Test the Pipeline

```bash
# Run the transaction simulator to generate test data
make run-simulator

# View RetentionCast consumer logs
make logs

# View simulator logs
make logs-simulator
```

### Verify Results

```bash
# Port-forward to PostgreSQL
kubectl port-forward -n retentioncast svc/postgres 5432:5432 &

# Query the RFM analytics table
psql -h localhost -U postgres -d postgres -c "
SELECT user_id, frequency, total_order_value,
       retention_campaign_target_date
FROM rfm
ORDER BY user_id
LIMIT 10;"
# Password: postgres
```

### Access Kafka UI

```bash
# Get Minikube IP and access at http://<minikube-ip>:30080
minikube ip

# Or use port-forwarding
kubectl port-forward -n retentioncast svc/kafka-ui 8080:8080
# Access at http://localhost:8080
```

### Cleanup

```bash
# Delete all resources
make clean

# Stop Minikube
minikube stop
```

### Detailed Documentation

For detailed setup, configuration, troubleshooting, and production considerations, see [k8s/k8s.md](k8s/k8s.md).

### Available Makefile Targets

**Setup & Deployment:**
- `make start` - Start Minikube cluster
- `make build` - Build both container images
- `make build-retentioncast` - Build only RetentionCast consumer
- `make build-simulated-shop` - Build only transaction simulator
- `make deploy` - Deploy all Kubernetes resources (Kafka + apps)

**Running & Testing:**
- `make run-simulator` - Run transaction simulator and show output
- `make logs` - Follow RetentionCast consumer logs (live)
- `make logs-simulator` - Follow simulator logs (live)
- `make logs-tail` - View last 50 lines of RetentionCast logs

**Status & Debugging:**
- `make status` - View all resources (single namespace)
- `make status-kafka` - View Kafka resources only
- `make describe-retentioncast` - Detailed pod information for consumer
- `make describe-simulator` - Detailed pod information for simulator

**Maintenance:**
- `make restart` - Restart RetentionCast consumer
- `make clean` - Delete all Kubernetes resources

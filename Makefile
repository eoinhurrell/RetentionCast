.PHONY: start build build-retentioncast build-simulated-shop deploy logs logs-simulator status clean restart run-simulator

start:
	minikube start --cpus=4 --memory=8192

build:
	eval $$(minikube docker-env) && \
	docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest . && \
	docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .

build-retentioncast:
	eval $$(minikube docker-env) && \
	docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .

build-simulated-shop:
	eval $$(minikube docker-env) && \
	docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .

deploy:
	@echo "Deploying Kafka cluster..."
	kubectl apply -f k8s/base/kafka/nodepool.yaml
	kubectl apply -f k8s/base/kafka/kafka.yaml
	@echo "Waiting for Kafka cluster to be ready..."
	kubectl wait --for=condition=Ready kafka/transactions-cluster -n retentioncast --timeout=300s
	@echo "Deploying application resources..."
	kubectl apply -k k8s/overlays/dev
	kubectl rollout status deployment/retentioncast -n retentioncast
	@echo "Deployment complete!"

logs:
	kubectl logs -f -l app.kubernetes.io/name=retentioncast -n retentioncast --all-containers=true

logs-simulator:
	kubectl logs -f -l app.kubernetes.io/name=simulated-shop -n retentioncast --all-containers=true

status:
	@echo "=== All Resources (retentioncast namespace) ==="
	kubectl get kafka,kafkanodepool -n retentioncast
	@echo ""
	kubectl get all -n retentioncast

status-kafka:
	kubectl get kafka,kafkanodepool,kafkaconnect,kafkaconnector -n retentioncast

run-simulator:
	@echo "Creating simulator job..."
	kubectl create -f k8s/base/simulated-shop/job.yaml || kubectl replace --force -f k8s/base/simulated-shop/job.yaml
	@echo "Waiting for simulator pod to start..."
	kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=simulated-shop -n retentioncast --timeout=60s || true
	@echo ""
	@echo "=== Simulator Output ==="
	kubectl logs -f -l app.kubernetes.io/name=simulated-shop -n retentioncast --all-containers=true

clean:
	@echo "Deleting all resources..."
	kubectl delete -k k8s/overlays/dev || true
	kubectl delete -f k8s/base/kafka/kafka.yaml || true
	kubectl delete -f k8s/base/kafka/nodepool.yaml || true

restart:
	kubectl rollout restart deployment/retentioncast -n retentioncast

logs-tail:
	kubectl logs -l app.kubernetes.io/name=retentioncast -n retentioncast --tail=50 --all-containers=true

describe-retentioncast:
	kubectl describe pod -l app.kubernetes.io/name=retentioncast -n retentioncast

describe-simulator:
	kubectl describe pod -l app.kubernetes.io/name=simulated-shop -n retentioncast

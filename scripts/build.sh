# scripts/build.sh
#!/bin/bash
set -e

# Ensure we're using minikube's Docker
eval $(minikube docker-env)

# Build both images from root directory
echo "Building retentioncast image..."
docker build -f apps/retentioncast/Dockerfile -t retentioncast:latest .

echo "Building simulated-shop image..."
docker build -f apps/simulated-shop/Dockerfile -t simulated-shop:latest .

echo "✅ Images built successfully"
docker images | grep -E "retentioncast|simulated-shop"

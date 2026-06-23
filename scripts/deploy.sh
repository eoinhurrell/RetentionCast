# scripts/deploy.sh
#!/bin/bash
set -e

# Apply all manifests using kustomize
kubectl apply -k k8s/base/

# Wait for retentioncast deployment to be ready
kubectl rollout status deployment/retentioncast -n retentioncast

echo "✅ Deployment complete"
kubectl get pods -n retentioncast -l app=retentioncast

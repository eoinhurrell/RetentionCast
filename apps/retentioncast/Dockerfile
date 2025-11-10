# syntax=docker/dockerfile:1
FROM python:3.11-slim as builder

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

# Set working directory
WORKDIR /app

# Copy shared library first
COPY apps/shared /app/shared

# Copy retentioncast project files
COPY apps/retentioncast/pyproject.toml /app/retentioncast/
COPY apps/retentioncast/retentioncast /app/retentioncast/retentioncast

# Install dependencies using uv
WORKDIR /app/retentioncast
RUN uv pip install --system --no-cache -e /app/shared
RUN uv pip install --system --no-cache -e .

# Final stage
FROM python:3.11-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN groupadd -r appuser && useradd -r -g appuser appuser

# Copy installed packages from builder
COPY --from=builder /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin
COPY --from=builder /app /app

# Set working directory
WORKDIR /app/retentioncast

# Switch to non-root user
USER appuser

# Run the consumer
CMD ["python", "-m", "retentioncast.consumer"]

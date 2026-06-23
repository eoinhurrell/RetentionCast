FROM python:3.11-slim as builder

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

# Set working directory
WORKDIR /app

# Copy shared library first
COPY apps/shared /app/shared

# Copy simulated-shop project files
COPY apps/simulated-shop/pyproject.toml /app/simulated-shop/
COPY apps/simulated-shop/simulated_shop /app/simulated-shop/simulated_shop

# Install dependencies using uv
WORKDIR /app/simulated-shop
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
WORKDIR /app/simulated-shop

# Switch to non-root user
USER appuser

# Run the simulator (uv is not present in the final stage; the package is
# installed system-wide, so invoke the module directly -- mirrors the
# retentioncast image).
CMD ["python", "-m", "simulated_shop.simulator"]

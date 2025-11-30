# ========================================
# Dockerfile - Olist E-Commerce Pipeline
# ========================================

FROM python:3.11-slim

# Metadata
LABEL maintainer="Colaborador A"
LABEL description="Olist E-Commerce Data Pipeline"
LABEL version="1.0"

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DEBIAN_FRONTEND=noninteractive

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy requirements first (for better caching)
COPY requirements.txt .

# Install Python dependencies
RUN pip install --upgrade pip setuptools wheel && \
    pip install -r requirements.txt

# Copy application code
COPY src/ ./src/
COPY config/ ./config/
COPY data/ ./data/
COPY notebooks/ ./notebooks/
COPY sql/ ./sql/
COPY scripts/ ./scripts/

# Create necessary directories
RUN mkdir -p /app/logs /app/data/raw /app/data/processed

# Set Python path
ENV PYTHONPATH=/app:$PYTHONPATH

# Create non-root user for security
RUN useradd -m -u 1000 pipeline && \
    chown -R pipeline:pipeline /app

# Switch to non-root user
USER pipeline

# Default command (can be overridden in docker-compose)
CMD ["python", "-m", "src.orchestration.pipeline", "--layer", "all"]

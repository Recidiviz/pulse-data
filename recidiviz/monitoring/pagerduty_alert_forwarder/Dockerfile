# Multi-stage build for alert forwarder service
FROM python:3.11-slim AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Create virtualenv
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# The pip and setuptools that ensurepip seeds into the venv are frozen at whatever the
# base image shipped, so --pull alone never refreshes them. setuptools also vendors
# jaraco.context and wheel, which are scanned as separate packages. Upgrade both here;
# the whole venv is copied into the final stage.
RUN pip install --no-cache-dir --upgrade pip setuptools

# Copy and install requirements
COPY recidiviz/monitoring/pagerduty_alert_forwarder/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Final stage - minimal runtime image
FROM python:3.11-slim

# Apply any Debian security updates published since the base image was cut. The base
# image tag is rebuilt on its own cadence, so without this the OS packages stay frozen
# at whatever shipped with it. Build with --pull --no-cache so this layer actually runs.
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*

# The base interpreter at /usr/local ships its own pip and setuptools, and the scanner
# reads them even though the app runs out of /opt/venv. setuptools vendors jaraco.context
# and wheel, which are reported as packages in their own right. Absolute path because
# PATH is pointed at the venv below.
RUN /usr/local/bin/pip install --no-cache-dir --upgrade pip setuptools

# Copy virtualenv from builder
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Create app directory
WORKDIR /app

# Copy application code
COPY recidiviz/monitoring/pagerduty_alert_forwarder/ /app/recidiviz/monitoring/pagerduty_alert_forwarder/
COPY recidiviz/__init__.py /app/recidiviz/
COPY recidiviz/monitoring/__init__.py /app/recidiviz/monitoring/

# Create directory for config
RUN mkdir -p /app/config

# Copy default configuration
COPY recidiviz/monitoring/pagerduty_alert_forwarder/config.yaml /app/config/config.yaml

# Set Python path
ENV PYTHONPATH=/app

# Run as non-root user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Expose port
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import requests; requests.get('http://localhost:8080/health', timeout=3)"

# Run the server
CMD ["python", "-m", "recidiviz.monitoring.pagerduty_alert_forwarder.server"]

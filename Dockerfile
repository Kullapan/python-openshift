# Use a standard, official slim Python base image
FROM python:3.11-slim

# Set environment variables to optimize Python runtime behavior inside the container
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

# Install system dependencies
# psycopg2-binary and confluent-kafka come with pre-compiled wheels,
# but we install ca-certificates and curl for external API communication and readiness checks.
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Set the working directory inside the container
WORKDIR /app

# Copy the requirements file first to utilize Docker build cache layer caching
COPY requirements.txt /app/

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application source code
COPY app/ /app/app/
COPY main.py /app/

# Create a non-root user (appuser, UID 1001)
# OpenShift SCC requires containers to run as non-root.
# CRITICAL: On OpenShift, containers run with an arbitrary user ID that is a member of the root group (GID 0).
# Thus, we assign the group of our directory and files to group 0 (root) and grant read/write/execute permissions.
RUN useradd -u 1001 -g 0 -M -s /usr/sbin/nologin appuser && \
    chgrp -R 0 /app && \
    chmod -R g+rwX /app

# Switch to the non-root user (UID 1001)
USER 1001

# Document port usage (if a web server is added later; not strictly required for this console prototype)
EXPOSE 8080

# Default entry point command to run the verification suite
CMD ["python", "main.py"]

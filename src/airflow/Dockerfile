# Base image: official Apache Airflow 2.10.5
FROM apache/airflow:2.10.5

# Switch to root to perform privileged operations
USER root

# Create the models directory and grant ownership to the airflow user
RUN mkdir -p /app/models && chown -R airflow:root /app/models

# Switch to airflow user to install dependencies
USER airflow

# Copy requirements file into the container
COPY requirements.txt /tmp/requirements.txt

# Install Python packages
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Ensure the container runs as the airflow user
USER airflow

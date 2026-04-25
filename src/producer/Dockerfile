FROM python:3.10.18-slim-bookworm

#Set environment variables
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=UTF-8

WORKDIR /app

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*

# # Full build dependencies - only needed if building librdkafka from source (e.g. for SSL/SASL in prod)
# RUN apt-get update && \
#     apt-get install -y --no-install-recommends \
#     curl \
#     gnupg \
#     gcc \
#     g++ \
#     build-essential \
#     libsasl2-dev \
#     libssl-dev \
#     python3-dev \
#     pkg-config \
#     && rm -rf /var/lib/apt/lists/*

# # Manually install librdkafka with SASL/SSL support - only needed for production with SSL
# RUN curl -fsSL https://github.com/confluentinc/librdkafka/archive/refs/tags/v2.3.0.tar.gz -o librdkafka.tar.gz && \
#     tar -xzf librdkafka.tar.gz && \
#     cd librdkafka-2.3.0 && \
#     ./configure --enable-sasl --enable-ssl && \
#     make && \
#     make install && \
#     ldconfig && \
#     cd .. && \
#     rm -rf librdkafka-2.3.0 librdkafka.tar.gz

# Copy requirements and Install Python dependencies
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy the rest of the application code
COPY . .

# Entrypoint to run the producer
ENTRYPOINT ["python3", "main.py"]


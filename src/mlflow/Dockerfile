FROM python:3.10.18-slim-bookworm
WORKDIR /app
COPY requirements.txt /app/requirements.txt

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY . .

# Expose the MLflow tracking server port
EXPOSE 5500

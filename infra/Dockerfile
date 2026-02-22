# Use a lightweight Python 2026 base image
FROM python:3.11-slim

# Set the working directory inside the container
WORKDIR /app

# Copy the requirements first (to use Docker caching)
COPY infra/requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of your producer code
COPY producer/producer.py .

# Start the producer
CMD ["python", "producer.py"]
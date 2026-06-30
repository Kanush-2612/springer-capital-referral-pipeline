# Use official Python image as the base
FROM python:3.11-slim

# Spark needs a JDK at runtime
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3

# Set working directory
WORKDIR /app

# Copy requirements file and install dependencies first (better layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY profiling.py referral_pipeline.py ./

# Default data/output locations inside the container.
# These are meant to be overridden by mounting host volumes at "docker run" time:
#   -v $(pwd)/data:/data -v $(pwd)/output:/output
ENV DATA_DIR=/data
ENV OUTPUT_DIR=/output

RUN mkdir -p /data /output

# Command to run the application.
# Runs data profiling first, then the main referral report pipeline.
CMD ["sh", "-c", "python3 profiling.py && python3 referral_pipeline.py"]

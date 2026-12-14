FROM python:3.14-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY dataIngestion.py dataProces.py servingApi.py kafkaForwarder.py ./

RUN mkdir -p /app/delta_data

EXPOSE 8000 8001

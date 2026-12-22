FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar -o /opt/postgresql.jar
USER airflow
RUN pip install --no-cache-dir apache-airflow==2.10.5 pyspark==3.5.5 clickhouse-connect==0.8.18

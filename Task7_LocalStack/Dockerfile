# Use the official Airflow image as a base
FROM apache/airflow:2.7.1

# Switch to root to install system packages
USER root
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk procps && \
    apt-get clean

# Set JAVA_HOME environment variable
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Switch back to airflow user
USER airflow
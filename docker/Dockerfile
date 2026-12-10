# bookworm fixa o Debian 12, que tem openjdk-17 (o slim "latest" já é trixie, sem JDK 17)
FROM python:3.11-slim-bookworm

# Java necessário para execução do Spark
RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Symlink independe da arquitetura (amd64 ou arm64)
RUN ln -s "$(dirname $(dirname $(readlink -f $(which java))))" /opt/java
ENV JAVA_HOME=/opt/java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

CMD ["python", "--version"]

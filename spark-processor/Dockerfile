FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jdk-headless \
    wget \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV SPARK_JARS_DIR=/opt/spark-jars

RUN mkdir -p $SPARK_JARS_DIR && \
    wget -q -P $SPARK_JARS_DIR \
        https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
        https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

COPY processor.py .

CMD ["spark-submit", \
     "--master", "local[2]", \
     "--jars", "/opt/spark-jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,/opt/spark-jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar,/opt/spark-jars/kafka-clients-3.4.1.jar,/opt/spark-jars/commons-pool2-2.11.1.jar", \
     "processor.py"]

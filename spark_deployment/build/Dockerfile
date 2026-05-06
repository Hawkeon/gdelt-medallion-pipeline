FROM ubuntu:22.04

ARG SPARK_VERSION=3.5.8

ENV DEBIAN_FRONTEND=noninteractive


RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      sudo \
      curl \
      vim \
      unzip \
      rsync \
      openjdk-17-jdk \
      build-essential \
      software-properties-common \
      python3-pip \
      ssh \
      maven && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*


ENV SPARK_HOME=/opt/spark
ENV HADOOP_HOME=/opt/hadoop

RUN mkdir -p ${HADOOP_HOME} && mkdir -p ${SPARK_HOME}
WORKDIR ${SPARK_HOME}


RUN curl -fsSL --retry 3 --retry-all-errors --retry-delay 5 https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz -o spark-${SPARK_VERSION}-bin-hadoop3.tgz \
 && tar xvzf spark-${SPARK_VERSION}-bin-hadoop3.tgz --directory /opt/spark --strip-components 1 \
 && rm -rf spark-${SPARK_VERSION}-bin-hadoop3.tgz

# # Download and install Kafka connector for Spark Structured Streaming with all dependencies
# # Use Maven to download the package and all its transitive dependencies
# RUN mkdir -p ${SPARK_HOME}/jars && \
#     mkdir -p /tmp/maven-deps && \
#     cd /tmp/maven-deps && \
#     printf '<?xml version="1.0" encoding="UTF-8"?>\n\
# <project xmlns="http://maven.apache.org/POM/4.0.0"\n\
#          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"\n\
#          xsi:schemaLocation="http://maven.apache.org/POM/4.0.0\n\
#          http://maven.apache.org/xsd/maven-4.0.0.xsd">\n\
#   <modelVersion>4.0.0</modelVersion>\n\
#   <groupId>com.example</groupId>\n\
#   <artifactId>kafka-deps</artifactId>\n\
#   <version>1.0</version>\n\
#   <dependencies>\n\
#     <dependency>\n\
#       <groupId>org.apache.spark</groupId>\n\
#       <artifactId>spark-sql-kafka-0-10_2.12</artifactId>\n\
#       <version>%s</version>\n\
#     </dependency>\n\
#   </dependencies>\n\
# </project>\n' "${SPARK_VERSION}" > pom.xml && \
#     mvn dependency:copy-dependencies -DoutputDirectory=target/dependency && \
#     cp target/dependency/*.jar ${SPARK_HOME}/jars/ && \
#     rm -rf /tmp/maven-deps



# =========================
# Install Delta Lake JARs
# =========================
# =========================
# Install Delta Lake JARs (FULL)
# =========================
ARG DELTA_VERSION=3.2.0

RUN mkdir -p ${SPARK_HOME}/jars && \
    curl -L \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
      -o ${SPARK_HOME}/jars/delta-spark.jar && \
    curl -L \
      https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar \
      -o ${SPARK_HOME}/jars/delta-storage.jar


COPY requirements.txt ./requirements.txt
RUN pip3 install --no-cache-dir --default-timeout=1000 -r requirements.txt


ENV PATH="/opt/spark/sbin:/opt/spark/bin:${PATH}"
ENV SPARK_HOME="/opt/spark"
ENV SPARK_MASTER="spark://spark-master:7077"
ENV SPARK_MASTER_HOST spark-master
ENV SPARK_MASTER_PORT 7077
ENV PYSPARK_PYTHON python3
ENV SPARK_SQL_EXTENSIONS=io.delta.sql.DeltaSparkSessionExtension
ENV SPARK_SQL_CATALOG=org.apache.spark.sql.delta.catalog.DeltaCatalog


# Optional: copy spark-defaults if present (skip if not available)
# COPY conf/spark-defaults.conf "$SPARK_HOME/conf"
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]




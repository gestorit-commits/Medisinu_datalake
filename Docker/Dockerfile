FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV SPARK_VERSION=3.4.1
ENV HADOOP_VERSION=3.3.4
ENV SPARK_HOME=/opt/spark
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin:$HADOOP_HOME/bin


RUN apt-get update && apt-get install -y \
    openjdk-11-jdk \
    wget \
    curl \
    procps \
    python3.10 \
    python3-pip \
    python3.10-venv \
    git \
    ca-certificates \
&& ln -s /usr/bin/python3.10 /usr/bin/python \
&& rm -rf /var/lib/apt/lists/*


RUN wget https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
&& tar -xzf spark-${SPARK_VERSION}-bin-hadoop3.tgz \
&& mv spark-${SPARK_VERSION}-bin-hadoop3 ${SPARK_HOME} \
&& rm spark-${SPARK_VERSION}-bin-hadoop3.tgz


RUN wget https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
&& tar -xzf hadoop-${HADOOP_VERSION}.tar.gz \
&& mv hadoop-${HADOOP_VERSION} ${HADOOP_HOME} \
&& rm hadoop-${HADOOP_VERSION}.tar.gz


RUN mkdir -p /opt/drivers \
&& wget -O mssql-jdbc-12.10.0.tar.gz "https://go.microsoft.com/fwlink/?linkid=2310307" \
&& tar -xzf mssql-jdbc-12.10.0.tar.gz \
&& find . -name "mssql-jdbc-*.jre11.jar" -exec cp {} /opt/drivers/mssql-jdbc-12.10.0.jre11.jar \; \
&& rm -rf mssql-jdbc-12.10.0.tar.gz sqljdbc_* \
&& chmod 644 /opt/drivers/mssql-jdbc-12.10.0.jre11.jar


RUN pip install --no-cache-dir pyspark


RUN echo "spark.master local[*]" > ${SPARK_HOME}/conf/spark-defaults.conf \
&& echo "spark.sql.adaptive.enabled true" >> ${SPARK_HOME}/conf/spark-defaults.conf \
&& echo "spark.sql.adaptive.coalescePartitions.enabled true" >> ${SPARK_HOME}/conf/spark-defaults.conf \
&& echo "spark.driver.extraClassPath /opt/drivers/mssql-jdbc-12.10.0.jre11.jar" >> ${SPARK_HOME}/conf/spark-defaults.conf \
&& echo "spark.executor.extraClassPath /opt/drivers/mssql-jdbc-12.10.0.jre11.jar" >> ${SPARK_HOME}/conf/spark-defaults.conf

WORKDIR /app

COPY DockerProy.tar /app/
RUN tar -xf /app/DockerProy.tar -C /app && rm /app/DockerProy.tar

CMD ["tail", "-f", "/dev/null"]
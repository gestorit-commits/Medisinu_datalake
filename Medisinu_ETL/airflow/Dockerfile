FROM apache/airflow:2.7.1


USER root


RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-11-jdk-headless \
        procps \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*


ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64


RUN java -version && javac -version


USER airflow


RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    python-dotenv==1.0.0 \
    pandas==1.5.3 \
    openpyxl==3.1.2

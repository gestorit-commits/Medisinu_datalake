import os
from dotenv import load_dotenv

# CONFIG
JAVA_HOME = "/usr/lib/jvm/java-11-openjdk-amd64"
SPARK_HOME = "/opt/spark"
HADOOP_HOME = "/opt/hadoop"
JAR_PATH = "/opt/drivers/mssql-jdbc-12.10.0.jre11.jar"

ACCOUNT = os.getenv("ACC")
KEY = os.getenv("KEY")
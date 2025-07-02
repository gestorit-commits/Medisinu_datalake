from dotenv import load_dotenv
import os

load_dotenv()

JAVA_HOME = "/usr/lib/jvm/java-11-openjdk-amd64"
SPARK_HOME = "/opt/spark"
HADOOP_HOME = "/opt/hadoop"

PROPERTIES = {
    "user" : os.getenv("DB_USER"),
    "password" : os.getenv("PASSWORD"),
    "driver" : os.getenv("DRIVER")
}

URL_SQL = os.getenv("URL_DATABASE")

DOCKER_PARQUET_PATH = '/app/Files/'

CONTAINER = os.getenv("CONTAINER")

ACC_KEY = os.getenv("ACCESS_KEY")

ACCOUNT = os.getenv("ACCOUNT")

BLOB_PATH = f"wasbs://{CONTAINER}@{ACCOUNT}.blob.core.windows.net/Gomedisys/"
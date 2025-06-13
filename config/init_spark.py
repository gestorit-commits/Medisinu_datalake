import os
import findspark
from environment.vars import SPARK_HOME,HADOOP_HOME,JAVA_HOME,ACCOUNT,ACC_KEY

os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["SPARK_HOME"] = SPARK_HOME
os.environ["HADOOP_HOME"] = HADOOP_HOME

JAR_PATH = '/opt/drivers/mssql-jdbc-12.10.0.jre11.jar'

findspark.init(SPARK_HOME)

from pyspark.conf import SparkConf
from pyspark.sql import SparkSession
from logs.config import logger

def init_spark() -> SparkSession:
    """
    Initializes the Spark session with the JDBC driver configured.

    Returns:
        SparkSession: A Spark session configured with the JDBC driver and Azure Blob Storage settings.

    If an error occurs during initialization, it logs the error and returns None.
    """
    conf = SparkConf() \
        .setAppName("medisinu") \
        .set("spark.jars", JAR_PATH) \
        .set("spark.driver.extraClassPath", JAR_PATH)


    try:
        spark = SparkSession.builder \
            .appName("medisinu") \
            .config(conf=conf) \
            .config("spark.jars.packages", 
                    "org.apache.hadoop:hadoop-azure:3.3.1,com.microsoft.azure:azure-storage:8.6.6") \
            .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.blob.core.windows.net", ACC_KEY) \
            .getOrCreate()

        logger.info("SparkSession created correctly with the JDBC driver.")
        return spark
    except Exception as e:
        logger.error(f"An error occurred creating the Spark session: {e}")
        return None




def close_spark(spark_session:SparkSession) -> None:
    """
    Closes the spark session
    Args:
        spark_session (SparkSession): The Spark session to close.
    """
    if spark_session is not None:
        spark_session.stop()
        logger.info("Session successfully closed")
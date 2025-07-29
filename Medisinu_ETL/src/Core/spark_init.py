import os 
from typing import Optional, Dict 
from enum import Enum 

from src.environment.vars import JAVA_HOME, SPARK_HOME, HADOOP_HOME, JAR_PATH


if JAVA_HOME:
    os.environ["JAVA_HOME"] = JAVA_HOME
    print(f"JAVA_HOME configurado: {JAVA_HOME}")
    
    
    java_bin = os.path.join(JAVA_HOME, 'bin', 'java')
    if not os.path.exists(java_bin):
        print(f"ADVERTENCIA: No se encontró Java en {java_bin}")
    else:
        print(f"Java encontrado en: {java_bin}")
else:
    print("ADVERTENCIA: JAVA_HOME no está configurado")



from pyspark import SparkConf
from pyspark.sql import SparkSession 

class SessionType(Enum):
    LOCAL_FILES = "local_files"
    BLOB_STORAGE = "blob_storage"

def init_spark(
    work_flow_name: str,
    session_type: SessionType = SessionType.LOCAL_FILES,
    blob_account: Optional[str] = None,
    blob_key: Optional[str] = None,
    logger: Optional[object] = None
) -> SparkSession:
    """
    Initializes a Spark session in base of the configurations

    Args:
        - work_flow_name (str): Name of the workflow to be executed.
        - session_type (SessionType): Type of Spark session to initialize.
        - blob_account (Optional[str]): Azure Blob Storage account name, if applicable.
        - blob_key (Optional[str]): Azure Blob Storage account key, if applicable.
        - logger (Optional[object]): Logger object for logging messages.

    Returns: 
        - SparkSession: Configured Spark session.
    """
    try:

        logger.info(f"JAVA_HOME: {JAVA_HOME}")
        logger.info("Configuración Docker - usando PySpark con packages de Maven")

        conf = SparkConf().setAppName(f"Medisinu : {work_flow_name}")
        
        
        conf.set("spark.driver.host", "localhost")
        conf.set("spark.driver.port", "0")  
        conf.set("spark.driver.memory", "1g")
        conf.set("spark.executor.memory", "1g")
        conf.set("spark.sql.adaptive.enabled", "true")
        conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        
        
        builder = SparkSession.builder.appName(work_flow_name).config(conf=conf)

        if session_type == SessionType.LOCAL_FILES:
            builder = builder.config("spark.sql.adaptive.enabled", "true")
            if logger:
                logger.info("Configuring Spark Session for local files")

        elif session_type == SessionType.BLOB_STORAGE:
            if not blob_account or not blob_key:
                raise ValueError("Blob account and key must be provided for BLOB_STORAGE session type.")

            
            packages = [
                "org.apache.hadoop:hadoop-azure:3.3.1",
                "com.microsoft.azure:azure-storage:8.6.6", 
                "com.microsoft.sqlserver:mssql-jdbc:12.10.0.jre11"
            ]
            
            builder = builder.config("spark.jars.packages", ",".join(packages)) \
                            .config(f"spark.hadoop.fs.azure.account.key.{blob_account}.blob.core.windows.net", blob_key)
            
            if logger:
                logger.info("Configurando Spark para Azure Blob Storage (Docker)")
                logger.info(f"Packages: {', '.join(packages)}")

        else:
            raise ValueError(f"Unsupported session type: {session_type}")

        return builder.getOrCreate()

    except Exception as e:
        if logger:
            logger.error(f"Error initializing Spark session: {e}")
        raise e

def init_spark_local_files(work_flow_name: str, logger: Optional[object] = None) -> SparkSession:
    """
    Initializes a Spark session for local files.

    Args:
        - work_flow_name (str): Name of the workflow to be executed.
        - logger (Optional[object]): Logger object for logging messages.

    Returns:
        - SparkSession: Configured Spark session.
    """
    return init_spark(work_flow_name, SessionType.LOCAL_FILES, logger=logger)

def init_spark_blob_storage(work_flow_name: str, blob_account: str, blob_key: str, logger: Optional[object] = None) -> SparkSession:
    """
    Initializes a Spark session for Azure Blob Storage.

    Args:
        - work_flow_name (str): Name of the workflow to be executed.
        - blob_account (str): Azure Blob Storage account name.
        - blob_key (str): Azure Blob Storage account key.
        - logger (Optional[object]): Logger object for logging messages.

    Returns:
        - SparkSession: Configured Spark session.
    """
    return init_spark(work_flow_name, SessionType.BLOB_STORAGE, blob_account, blob_key, logger)

def close_spark(spark: SparkSession):
    """Closes the Spark session"""
    if spark:
        spark.stop()

def basic_spark_session() -> SparkSession:
    """
    Initializes a basic Spark session with default configurations for Docker.
    """
    conf = SparkConf().setAppName("Medisinu")
    return SparkSession.builder.config(conf=conf).getOrCreate()
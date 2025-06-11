from dotenv import load_dotenv
import os

load_dotenv()

# Path del jar de Java
JAR_PATH = os.getenv("JAR_PATH")

# Path de JDK de Java
JAVA_HOME = os.getenv("JAVA_HOME")

# Path de Hadoop 
HADOOP_HOME = os.getenv("HADOOP_HOME")

# Path de Spark
SPARK_HOME = os.getenv("SPARK_HOME")

# Url de la base de datos
URL_SQL = os.getenv("URL_DATABASE")

# Url de el blob storage
BLOB_URL = os.getenv("BLOB_CONN")

# Container blob storage
CONTAINER = os.getenv("CONTAINER")

# Usuario, contrasena y driver
PROPERTIES = {
    "user" : os.getenv("DB_USER"),
    "password" : os.getenv("PASSWORD"),
    "driver" : os.getenv("DRIVER")
}

# Ruta de guardado de los archivos parquets
PARQUET_PATH = r'C:\Users\adminMedisinu\Desktop\medisinu\Files\\'


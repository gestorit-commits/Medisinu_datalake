import findspark
import os
from environment.vars import JAR_PATH, JAVA_HOME, HADOOP_HOME, SPARK_HOME
from logs.config import logger


# Inicializacion de variables para el pyspark

os.environ['JAVA_HOME'] = JAVA_HOME
os.environ['SPARK_HOME'] = SPARK_HOME
os.environ['HADOOP_HOME'] = HADOOP_HOME

findspark.init(SPARK_HOME)

#No mover estas importaciones
from pyspark.conf import SparkConf
from pyspark.sql import SparkSession

# Ruta absoluta al archivo log4j.properties
LOG4J_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), 'log4j.properties'))

def init_spark():
    """
    Función que inicializa la sesion de spark 

    Returns: Sesion de Spark si se inicializo correctamente, de otra forma devolvera un error

    """
    conf = SparkConf() \
    .setAppName("medisinu") \
    .set("spark.jars", JAR_PATH) \
    .set("spark.driver.extraClassPath", JAR_PATH) \
    .set("spark.executor.extraClassPath", JAR_PATH) \
    .set("spark.driver.extraJavaOptions", f"-Dlog4j.configuration=file:{LOG4J_PATH} -Djava.library.path={os.path.join(HADOOP_HOME, 'lib', 'native')}") \
    .set("spark.executor.extraJavaOptions", f"-Dlog4j.configuration=file:{LOG4J_PATH} -Djava.library.path={os.path.join(HADOOP_HOME, 'lib', 'native')}") \
    .set("spark.driver.extraLibraryPath", os.path.join(HADOOP_HOME, 'lib', 'native')) \
    .set("spark.executor.extraLibraryPath", os.path.join(HADOOP_HOME, 'lib', 'native')) \
    .set("spark.sql.adaptive.enabled","true")   # Activacion y desactivacion de Adaptive Query Exception


    try:
        spark = SparkSession.builder \
            .config(conf=conf) \
            .getOrCreate()
        
        logger.info("Se ha creado la conexion de Spark correctamente")
        return spark
        
    except Exception as e:
        raise Exception(f"Error al crear la sesión de Spark: {e}")
    

def cleanup_spark_session(spark_session):
    """
    Limpia la sesión de Spark y libera recursos

    Args:
        spark_session: Sesion de Spark a limpiar    

    Returns: Nada
    """
    if spark_session:
        try:
            spark_session.stop()
            logger.info("Sesión de Spark cerrada correctamente")
        except Exception as e:
            logger.error(f"Error al cerrar la sesión de Spark: {e}")


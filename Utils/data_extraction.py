from config.init_spark import init_spark, cleanup_spark_session
from logs.config import logger
from environment.vars import URL_SQL,PROPERTIES

from Utils.db_utils import count_rows,get_partition_column_fuzzy

import traceback
import time

def get_data(spark_session):
    
    start_time = time.time()
    if spark_session is None:
        spark_session = init_spark()
        logger.info("Sesión de Spark inicializada correctamente")
    
    table_name = 'diagnostics'


    max_rows = count_rows(spark_session, table_name)
    partition_col = get_partition_column_fuzzy(spark_session, table_name)


    try:


        enhanced_properties = PROPERTIES.copy()
        enhanced_properties.update({
            "fetchsize": "5000",
            "queryTimeout": "300",
            "socketTimeout": "300000",
            "loginTimeout": "30"
        })

        optimal_partitions = min(spark_session.sparkContext.defaultParallelism, max_rows // 10000, 10)
        if optimal_partitions < 1:
            optimal_partitions = 1

        start_download = time.time()
        if partition_col and max_rows > 5000:
            df = spark_session.read.jdbc(
                url=URL_SQL, 
                table=table_name, 
                properties=enhanced_properties,
                column=partition_col,
                lowerBound=1,
                upperBound=max_rows,
                numPartitions=optimal_partitions
            )
        else:
            logger.info("Leyendo tabla sin particionado")
            df = spark_session.read.jdbc(url=URL_SQL, table=table_name, properties=enhanced_properties)
        download_time = time.time() - start_download
        logger.info(f"Bajada de datos de la tabla {table_name} completada en {download_time:.2f} segundos")
        
        end_time = time.time()

        logger.info(f"Tiempo de ejecucion: {end_time - start_time:.2f} segundos")
        logger.info(f"Dataframe obtenido exitosamente con {df.count()} registros")
        
    except Exception as e:
        logger.error(f"Error al obtener datos de la tabla {table_name}: {e}")
        traceback.print_exc()


def get_data_with_retry(spark):
    get_data(spark)

"""
def tests():
    global spark_session

    try:
        get_data_with_retry(None)
    except KeyboardInterrupt:
        logger.info("Proceso interrumpido por el usuario")
    except Exception as e:
        logger.error(f"Error en el proceso principal: {e}")
        traceback.print_exc()
    finally:
        cleanup_spark_session(spark_session)
        logger.info("Proceso finalizado")
"""


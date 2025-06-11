from logs.config import logger
from environment.vars import URL_SQL,PROPERTIES
from time import time

def count_rows(spark, table_name):
    """
    Esta funcion recibe una sesion de spark y el nombre de una tabla
    Devuelve el numero de filas de la tabla
    Si no encuentra la tabla devuelve None
    """
    query = f"(SELECT COUNT(*) as total FROM [{table_name}]) as count_table"
    try:
        start_time = time()
        df = spark.read.jdbc(url=URL_SQL, table=query, properties=PROPERTIES)
        total = df.collect()[0]['total']
        elapsed = time() - start_time
        logger.info(f"Extracción de número de filas de {table_name} completada en {elapsed:.2f} segundos")
        return total
    except Exception as e:
        logger.error(f"Error al contar las filas de la tabla {table_name}: {e}")
        return None
    
def get_partition_column_fuzzy(spark, table_name):
    """
    Esta funcion recibe una sesion de spark y el nombre de una tabla
    Hara una busqueda con el prefijo id y el nombre de la tabla
    Devuelve la columna con la que se hara la particion
    Si no encuentra la tabla devuelve None
    """
    start_time = time()
    df = spark.read.jdbc(url=URL_SQL, table=table_name, properties=PROPERTIES)
    elapsed = time() - start_time
    logger.info(f"Extracción de columnas de {table_name} completada en {elapsed:.2f} segundos")
    columns = df.columns
    table_name_lower = table_name.lower()

    prefix = table_name_lower[:4]
    for col in columns:
        col_lower = col.lower()
        if col_lower.startswith('id') and prefix in col_lower:
            return col
    return None
    

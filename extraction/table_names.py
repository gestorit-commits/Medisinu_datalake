from environment.vars import PROPERTIES,URL_SQL
from logs.config import logger
def get_tables(spark):

    """
    Esta funcion recibe una sesion de spark y retorna el dataframe con el nombre de las tablas que se encuentran en la base de datos

    Returns: Un dataframe con todos los nombres de la base de datos

    """

    try:
        logger.info("Intentando traer las tablas de la base de datos")
        df = spark.read.jdbc(
            url=URL_SQL,
            table="(SELECT *  FROM information_schema.tables WHERE TABLE_SCHEMA = 'dbo' AND TABLE_TYPE = 'BASE TABLE') AS lista_tablas",
            properties=PROPERTIES
        )
        #.limit(5)  #Cambiar si se quieren traer n tablas o quitar para todas
        
        if df.rdd.isEmpty():
            logger.error("No se encontraron tablas en la base de datos")
            return None
        

        logger.info(f"Se encontraron {df.count()} tablas")

        return df

    except Exception as e:
        logger.error("Se ha encontrado un error al extraer el nombre de las tablas en la base de datos")
        logger.error(e)


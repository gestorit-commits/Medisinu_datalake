from pyspark.sql import SparkSession
from logging import Logger
from typing import List, Optional
from src.environment.vars import get_database_config

def collect_table_names_simple(spark_session: SparkSession, logger: Optional[Logger] = None, database_name: str = None) -> List[str]:
    """
    Collects table names from the Gomedisys database using automatic configuration.

    Args:
        spark_session (SparkSession): The Spark session to use for the connection.
        logger (Optional[Logger]): Logger object for logging messages.
        database_name (str, optional): Database name to connect to.

    Returns:
        List[str]: A list of table names in the database.
    """
    try:
        if logger:
            logger.info("Collecting table names from Gomedisys database")


        db_config = get_database_config(database_name)
        
        if logger:
            logger.info(f"Connecting to database: {db_config['url']}")

        df = spark_session.read.jdbc(
            url=db_config['url'],
            table="(SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'dbo' AND TABLE_TYPE = 'BASE TABLE') AS lista_tablas",
            properties=db_config['properties']
        )

        if logger:
            logger.info(f"Number of tables found: {df.count()}")
        
        if df.isEmpty():
            if logger:
                logger.warning("No tables found in the database")
            return []
        
        table_names = [row.TABLE_NAME for row in df.collect()]
        
        if logger:
            logger.info(f"Tables found: {', '.join(table_names[:10])}{'...' if len(table_names) > 10 else ''}")
        
        return table_names
        
    except Exception as e:
        if logger:
            logger.error(f"Error collecting table names: {e}")
        raise RuntimeError(f"Error al leer las tablas de Gomedisys: {e}")

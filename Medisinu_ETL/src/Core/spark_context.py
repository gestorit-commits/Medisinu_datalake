from contextlib import contextmanager
from typing import Generator
import logging

from pyspark.sql import SparkSession

from src.Core.spark_init import init_spark, SessionType

@contextmanager
def spark_session_manager(work_flow_name: str, session_type: SessionType = SessionType.LOCAL_FILES,
                          logger: logging.Logger = None) -> Generator[SparkSession, None, None]:
    """
    Context manager for creating and managing a Spark session.

    Args:
        work_flow_name (str): Name of the workflow.
        session_type (SessionType, optional): Type of Spark session. Defaults to SessionType.LOCAL_FILES.
        logger (logging.Logger, optional): Logger instance for logging. Defaults to None.

    Yields:
        SparkSession: The created Spark session.
    """
    spark = None
    try:
        spark = init_spark(
            work_flow_name=work_flow_name,
            session_type=session_type,
            logger=logger
        )

        if logger:
            logger.info(f"Spark session initialized for workflow: {work_flow_name}")
        
        yield spark

    except Exception as e:
        if logger:
            logger.error(f"Error initializing Spark session for workflow {work_flow_name}: {e}")
        raise
    finally:
        if spark:
            try:

                if logger:
                    logger.info(f"Stopping Spark session for workflow: {work_flow_name}")
                spark.stop()
                if logger:
                    logger.info(f"Spark session stopped for workflow: {work_flow_name}")
            except Exception as e:
                if logger:
                    logger.error(f"Error stopping Spark session for workflow {work_flow_name}: {e}")
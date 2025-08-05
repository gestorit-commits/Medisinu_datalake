from datetime import datetime
import logging
import os
from typing import List, Dict

from airflow.decorators import dag, task
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import count

from src.Core.spark_init import init_spark, SessionType
from src.Configs.Dags_config import EJECUCION_SHEETS, EJECUCION_COLUMN_NAMES, EJECUCION_MAP_COLUMN_EVENT
from src.File_detector.file_scanner import scan_files
from src.Consolidators.data_consolidator import consolidate_excel_data
from src.environment.vars import PGP_EJECUTION_DATA_SOURCE, med_environment, EJECUCION_PGP_TABLE
from src.Utils.db_utils import coordinator
from src.Transformations.Utils.General_Transformations import assign_values_in_base_dict, extract_month_and_year

def create_spark_session(work_flow_name: str, logger):
    return init_spark(
        work_flow_name=work_flow_name,
        session_type=SessionType.LOCAL_FILES,
        logger=logger
    )

@dag(
    dag_id='Ejecucion_pgp',
    description='Extrae y unifica datos de Excel y los inserta en BD',
    schedule_interval=None,
    catchup=False,
    start_date=datetime(2025, 1, 1),
    tags=['PGP', 'excel']
)
def ejecucion_pgp_dag():
    logger = logging.getLogger(__name__)

    @task
    def search_excel_files() -> List[str]:
        logger.info("Searching for Excel files in %s", PGP_EJECUTION_DATA_SOURCE)
        files: List[str] = scan_files(PGP_EJECUTION_DATA_SOURCE, "xlsx")
        if not files:
            raise FileNotFoundError("No Excel files found in the specified path")
        logger.info("Found %d files", len(files))
        return files

    @task
    def unified_excel_files(files: List[str]) -> str:
        try:
            logger.info("Uniting Excel files")
            spark: SparkSession = create_spark_session("Ejecucion_PGP", logger)
            consolidated_df: SparkDataFrame = consolidate_excel_data(
                spark=spark,
                file_paths=files,
                columns_name=EJECUCION_COLUMN_NAMES,
                sheets=EJECUCION_SHEETS,
                logger=logger,
                include_file_origin=True,
                origin_column_name='EVENTO',
            )

            temp_dir: str = "/opt/medisinu_etl/data/temp"
            os.makedirs(temp_dir, exist_ok=True)

            logger.info("Saving consolidated DataFrame to temporary directory: %s", temp_dir)
            temp_file_path: str = f"{temp_dir}/ejecucion_consolidated.parquet"
            consolidated_df.coalesce(1).write.mode("overwrite").parquet(temp_file_path)

            return temp_file_path
        except Exception as e:
            logger.error("Error during Excel file consolidation: %s", e)
            raise e
        finally:
            spark.stop()

    @task
    def data_transformation(temp_file_path: str) -> str:
        logger.info("Transforming data from %s", temp_file_path)
        spark: SparkSession = create_spark_session("Ejecucion_PGP", logger)
        try:
            df: SparkDataFrame = spark.read.parquet(temp_file_path)
            logger.info("Data loaded with %d rows", df.count())

            df = assign_values_in_base_dict(
                df=df,
                base_dict=EJECUCION_MAP_COLUMN_EVENT,
                column_name='EVENTO',
                logger=logger
            )

            temp_dir: str = "/opt/medisinu_etl/data/temp"
            os.makedirs(temp_dir, exist_ok=True) if not os.path.exists(temp_dir) else None
            temp_file_path = f"{temp_dir}/ejecucion_transformed.parquet"
            logger.info("Saving transformed DataFrame to %s", temp_file_path)

            df = extract_month_and_year(
                df=df,
                date_column='FECHA',
                month_column='MES',
                year_column='ANIO',
                logger=logger
            )

            df = df.groupBy(["MES", "CUP", "ANIO", "EVENTO"]).agg(count("*").alias("total"))

            df.coalesce(1).write.mode("overwrite").parquet(temp_file_path)
            return temp_file_path

        except Exception as e:
            logger.error("Error reading Parquet file: %s", e)
            raise e
        finally:
            spark.stop()  

    @task
    def coordinator_middleware(path:str) -> dict:
        """
        Middleware to coordinate the execution of tasks and handle exceptions.
        """

        spark: SparkSession = create_spark_session("Ejecucion_PGP_Coordinator", logger)
        try:
            df: SparkDataFrame = spark.read.parquet(path)
            execution_config = coordinator(
                df=df,
                task_type="io_bound",
                logger=logger   
            )
            logger.info("Coordinator function executed successfully")

            for key, value in execution_config.items():
                logger.info(f"{key}: {value}")

            return execution_config

        except Exception as e:
            logger.error(f"Error in coordinator middleware: {e}")
            raise e
        finally:
            spark.stop()

    
    @task
    def insert_data_to_database(temp_file_path:str,coordinator_config: dict) -> dict:
        """
        Insert processed data into the database using SparkNativeExecutor.
        
        Args:
            coordinator_config: Configuration from coordinator middleware
        
        Returns:
            dict: Execution results
        """
        logger.info("Starting database insertion process")
        
        spark = create_spark_session("Ejecucion_PGP_Database_Insert", logger)
        
        try:
            from src.Insertions.db_insertor import SparkNativeExecutor, ExecutionResult
            
            logger.info(f"Loading processed data from: {temp_file_path}")
            df = spark.read.parquet(temp_file_path)

            row_count = df.count()
            logger.info(f"Data loaded with {row_count} rows")
            
            if row_count == 0:
                logger.error("DataFrame is empty! No data to insert.")
                return {
                    "insertion_status": "failed",
                    "error": "DataFrame is empty",
                    "total_rows_processed": 0
                }
            
            logger.info(f"DEBUG: DataFrame schema: {df.schema}")
            logger.info(f"DEBUG: First 5 rows:")
            sample_data = df.limit(5).collect()
            for i, row in enumerate(sample_data):
                logger.info(f"   Row {i+1}: {row.asDict()}")
                
            executor = SparkNativeExecutor(
                coordinator_config=coordinator_config,
                execution_config=None  
            )

            def insert_partition_to_database(partition_data, **kwargs):
                """
                Function to insert a partition of data into the database.
                """
                import pandas as pd
                from sqlalchemy import create_engine
                import urllib.parse

                partition_list = list(partition_data)
                logger.info(f"DEBUG: Processing partition with {len(partition_list)} rows")
                
                try:
                    if not partition_list:
                        logger.warning("DEBUG: Empty partition received")
                        return {"status": "empty", "rows_inserted": 0}

                    logger.info(f"DEBUG: First row in partition: {partition_list[0]}")

                    HOST, USER, PASSWORD, DATABASE, DRIVER, ODBC_DRIVER = med_environment()


                    password_encoded = urllib.parse.quote_plus(PASSWORD)
                    connection_string = f"mssql+pyodbc://{USER}:{password_encoded}@{HOST}/{DATABASE}?driver={ODBC_DRIVER.replace(' ', '+')}"
                    
                    engine = create_engine(connection_string)
                    

                    if hasattr(partition_list[0], 'asDict'):
                        data_dicts = [row.asDict() for row in partition_list]
                        df_partition = pd.DataFrame(data_dicts)
                        
                    else:
                        df_partition = pd.DataFrame(partition_list)

                    
                    
                    

                    chunk_size = 500  
                    total_inserted = 0
                    

                    for i in range(0, len(df_partition), chunk_size):
                        chunk = df_partition.iloc[i:i + chunk_size]
                        logger.info(f"DEBUG: Inserting chunk {i//chunk_size + 1}/{(len(df_partition)//chunk_size) + 1} with {len(chunk)} rows")
                        
                        chunk.to_sql(
                            name=EJECUCION_PGP_TABLE,
                            con=engine,
                            if_exists='append',  
                            index=False,
                            method='multi',  
                            chunksize=100  
                        )
                        
                        total_inserted += len(chunk)
                        logger.info(f"DEBUG: Successfully inserted chunk, total so far: {total_inserted}")
                    
                    logger.info(f"SUCCESS: Inserted total {total_inserted} rows to {EJECUCION_PGP_TABLE}")
                    
                    return {
                        "status": "success",
                        "rows_inserted": total_inserted,
                        "target_table": EJECUCION_PGP_TABLE
                    }
                    
                except Exception as e:
                    import traceback
                    error_traceback = traceback.format_exc()
                    logger.error(f"ERROR in partition processing: {e}")
                    logger.error(f"Full traceback: {error_traceback}")
                    return {
                        "status": "failed", 
                        "error": str(e),
                        "traceback": error_traceback,
                        "rows_inserted": 0
                    }
            
            logger.info("Executing database insertion with SparkNativeExecutor")
            

            HOST, USER, PASSWORD, DATABASE, DRIVER , ODBC_DRIVER= med_environment()
            
            execution_result = executor.process_dataframe(
                df=df,
                processing_function=insert_partition_to_database,
                collect_results=True,  
                db_host=HOST,
                db_name=DATABASE,
                db_user=USER,
                db_password=PASSWORD,
                target_table='ejecucion_pgp_data'
            )
            
            # Log detallado del resultado
            logger.info("=== Detailed Execution Summary ===")
            logger.info(f"   Status: {execution_result.status.value}")
            logger.info(f"   Processed Rows: {execution_result.processed_rows:,}")
            logger.info(f"   Partitions Processed: {execution_result.partition_processed}")
            logger.info(f"   Failed Partitions: {len(execution_result.failed_partitions)}")
            logger.info(f"   Error Messages: {execution_result.error_message}")
            
            # Verificar si realmente se insertó
            if execution_result.processed_rows == 0:
                logger.error("ALERT: SparkNativeExecutor processed 0 rows!")
                logger.error("This suggests the partition function never received data")
                
                # Fallback - inserción directa sin SparkNativeExecutor
                logger.info("Attempting direct insertion as fallback...")
                
                data_list = df.collect()
                logger.info(f"Direct collect got {len(data_list)} rows")
                
                if data_list:
                    direct_result = insert_partition_to_database(data_list)
                    logger.info(f"Direct insertion result: {direct_result}")
                    
                    return {
                        "insertion_status": "success_direct",
                        "total_rows_processed": direct_result.get("rows_inserted", 0),
                        "method": "direct_fallback",
                        "spark_native_failed": True,
                        "direct_result": direct_result
                    }
            
            final_result = {
                "insertion_status": execution_result.status.value,
                "total_rows_processed": execution_result.processed_rows,
                "execution_time": execution_result.execution_time,
                "success_rate": execution_result.success_rate,
                "throughput": execution_result.throughput,
                "partitions_processed": execution_result.partition_processed,
                "failed_partitions": len(execution_result.failed_partitions),
                "error_messages": execution_result.error_message,
                "metadata": execution_result.metadata,
                "method": "spark_native_executor"
            }
            
            if execution_result.status.value in ["success", "completed"]:
                logger.info("Database insertion completed successfully!")
            else:
                logger.error("Database insertion failed or completed with errors")
            
            return final_result
            
        except Exception as e:
            import traceback
            logger.error(f"Critical error during database insertion: {e}")
            logger.error(f"Full traceback: {traceback.format_exc()}")
            return {
                "insertion_status": "failed",
                "error": str(e),
                "traceback": traceback.format_exc(),
                "total_rows_processed": 0
            }
        finally:
            spark.stop()
            logger.info("Database insertion session closed")


    excel_files = search_excel_files()
    consolidated_file = unified_excel_files(excel_files)
    transformed_file = data_transformation(consolidated_file)
    coordinator_function = coordinator_middleware(transformed_file)
    insert_data = insert_data_to_database(transformed_file, coordinator_function)
    
    coordinator_function >> insert_data

ejecucion_pgp = ejecucion_pgp_dag() 
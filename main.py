from config.init_spark import init_spark,cleanup_spark_session
from extraction.table_names import get_tables
from Utils.data_extraction import get_data_with_retry
from upload.upload_file import upload_file,test_blob_connection
from environment.vars import PARQUET_PATH
from Exceptions.exc import UploadError
from logs.config import logger
import traceback
import os

import time

if __name__ == '__main__':

    spark = init_spark()

    if spark is not None:

        df_tables = get_tables(spark)
        if df_tables is not None:
            print(df_tables)
            get_data_with_retry(spark)

        """
        


        test_blob_connection()

        archivos = [f for f in os.listdir(PARQUET_PATH) if os.path.isfile(os.path.join(PARQUET_PATH, f))]
        try:
            for archivo in archivos:
                archivo_path = os.path.join(PARQUET_PATH, archivo)
                upload_file(archivo_path)


              
        except UploadError as e:
            logger.error(f"No se pudo subir el archivo {e}")
        except Exception as critical:
            logger.critical(f'Ha ocurrido un error {critical}')
            logger.critical(traceback.print_exc())
        """

        cleanup_spark_session(spark)


            






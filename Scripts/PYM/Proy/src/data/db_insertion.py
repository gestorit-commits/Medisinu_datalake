import pandas as pd
import os
from dotenv import load_dotenv
import threading
from typing import List,Dict
from concurrent.futures import ThreadPoolExecutor,as_completed
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool
print_lock = threading.Lock()

load_dotenv()

TABLE = os.getenv('TABLE_NAME')

def analyze_dataframe_for_sql(df: pd.DataFrame) -> Dict[str, str]:
    """
    Analyzes the DataFrame to determine optimal SQL types for each column.
    Args:
        df (pd.DataFrame): The DataFrame to analyze.
    Returns:
        Dict[str, str]: A dictionary mapping column names to SQL types.
    """
    thread_safe_print("Analyzing DataFrame to determine optimal SQL types...")
   
    sql_types = {}
   
    for col in df.columns:
        thread_safe_print(f"Analyzing column: {col}")
       
       
        if 'FECHA' in col or col in ['PROXIMA_CONSULTA']:
            sql_types[col] = "DATETIME"
            thread_safe_print(f"  {col}: DATETIME (date column)")
            continue
       
       
        if df[col].dtype in ['int64', 'float64', 'int32', 'float32']:
            sql_types[col] = "FLOAT"
            thread_safe_print(f"  {col}: FLOAT (numeric column)")
        else:
           
            try:
               
                str_lengths = df[col].astype(str).str.len()
                max_length = str_lengths.max()
               
                if pd.isna(max_length) or max_length == 0:
                    sql_types[col] = "NVARCHAR(100)"
                    thread_safe_print(f"  {col}: NVARCHAR(100) (empty/null)")
                elif max_length <= 50:
                    sql_types[col] = "NVARCHAR(100)"
                    thread_safe_print(f"  {col}: NVARCHAR(100) (max length: {max_length})")
                elif max_length <= 255:
                    sql_types[col] = "NVARCHAR(500)"
                    thread_safe_print(f"  {col}: NVARCHAR(500) (max length: {max_length})")
                elif max_length <= 1000:
                    sql_types[col] = "NVARCHAR(2000)"
                    thread_safe_print(f"  {col}: NVARCHAR(2000) (max length: {max_length})")
                else:
                    sql_types[col] = "NVARCHAR(MAX)"
                    thread_safe_print(f"  {col}: NVARCHAR(MAX) (max length: {max_length})")
                   
            except Exception as e:
                sql_types[col] = "NVARCHAR(MAX)"
                thread_safe_print(f"  {col}: NVARCHAR(MAX) (error analyzing: {e})")
   
    return sql_types
 
def create_table_with_optimal_schema(df: pd.DataFrame,connection_string:str,engine) -> bool:
    """
    Creates or replaces the table with an optimal schema based on the DataFrame.
    Args:
        df (pd.DataFrame): The DataFrame to analyze and create the table schema.
    Returns:
        bool: True if the table was created successfully, False otherwise.
    """
    try:
        thread_safe_print("Creating table with optimal schema...")
       
       
        sql_types = analyze_dataframe_for_sql(df)
       
       
        create_sql = f"CREATE TABLE {TABLE} (\n"
       
        columns_sql = []
        for col, sql_type in sql_types.items():
           
            clean_col = col.replace(' ', '_').replace('-', '_')
            columns_sql.append(f"    [{clean_col}] {sql_type}")
       
        create_sql += ",\n".join(columns_sql)
        create_sql += "\n)"
       
        thread_safe_print(f"Generated CREATE TABLE statement:")
        thread_safe_print(create_sql)
       
       
       
        with engine.connect() as connection:
           
            try:
                connection.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
                thread_safe_print(f"Dropped existing table {TABLE}")
            except:
                pass
           
           
            connection.execute(text(create_sql))
            connection.commit()
           
            thread_safe_print(f"Table {TABLE} created successfully with optimal schema")
           
           
            thread_safe_print("\n=== SCHEMA SUMMARY ===")
            for col, sql_type in sql_types.items():
                thread_safe_print(f"  {col}: {sql_type}")
            thread_safe_print("=" * 50)
           
            return True
           
    except Exception as e:
        thread_safe_print(f"Error creating table: {e}")
        return False
    finally:
        if 'engine' in locals():
            engine.dispose()

def thread_safe_print(message):

    with print_lock:
        print(message)

def insert_chunk(chunk:pd.DataFrame, chunk_id: int,engine):
    """
    Insert a chunk of DataFrame into the SQL database.
    Args:
        chunk (pd.DataFrame): The DataFrame chunk to insert.
        chunk_id (int): The identifier for the chunk being inserted.
    Returns:
        dict: A dictionary containing the chunk ID and the result of the insertion.
    """
    try:
        thread_safe_print(f"Thread [{chunk_id}] is inserting into the database ")

        with engine.connect() as connection:
            chunk.to_sql(
                TABLE,
                con = connection,
                if_exists='append',
                index=False,
                method=None,
                chunksize=1000
            )


            thread_safe_print(f"Thread [{chunk_id}] finished inserting into the database")

            return {
                'chunk_id':chunk_id,
                'rows': len(chunk),
                'status':'success'
            }
    except Exception as e:
        thread_safe_print(f"Thread [{chunk_id}] failed to insert into the database: {e}")
        return {
            'chunk_id': chunk_id,
            'rows': len(chunk),
            'status': 'failed',
            'error': str(e)
        }
    finally:
        if 'engine' in locals():
            engine.dispose()

        


def save_to_sql(df: pd.DataFrame, connection_string:str) -> None:

    """
    Save a Polars DataFrame to a SQL Database.
    Args: 
        df (pl.DataFrame): The DataFrame to save.
    """
    try:
        engine = create_engine(
            connection_string,
            poolclass = NullPool,
            pool_pre_ping= False,
            pool_recycle=-1
        )

        chunk_size = 100
        max_workers = 4

        chunks: List = [df[i:i + chunk_size] for i in range(0, len(df), chunk_size)]


        results = []

        with ThreadPoolExecutor(max_workers = max_workers) as executor:
            future_to_chunk = {
                executor.submit(insert_chunk,chunk,engine,i+1):(chunk, i+1)
                for i, chunk in enumerate(chunks)
            }

            thread_safe_print("Starting to insert chunks into the database...")

            completed = 0
            failed = 0
            total_rows_processed = 0

            for future in as_completed(future_to_chunk): 
                chunk,chunk_id = future_to_chunk[future]
                try:
                    result = future.result()
                    results.append(result)
                    if result['status'] == 'success':
                        completed += 1
                        total_rows_processed += result['rows']
                        thread_safe_print(f"Chunk {chunk_id} inserted succesfully")
                    else:
                        failed += 1
                        thread_safe_print(f"Chunk {chunk_id} failed to insert: {result['error']}")
                except Exception as e:
                    thread_safe_print(f"An exception occurred while processing chunk {chunk_id}: {e}")
                    failed += 1     
    except Exception as e:
        thread_safe_print(f"An error occurred: {e}")
        raise e

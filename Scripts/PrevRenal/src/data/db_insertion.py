import os
import threading
from typing import Dict,List
import pandas as pd
import polars as pl
from concurrent.futures import ThreadPoolExecutor, as_completed
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool
from dotenv import load_dotenv
import time
 
load_dotenv()
 
 
 
TABLE = os.getenv('TABLE')
 
print_lock = threading.Lock()
 
def thread_safe_print(message):
    """
    Thread-safe printing
    """
    with print_lock:
        print(message)
 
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
 
def create_table_with_optimal_schema(df: pd.DataFrame, connection_string: str) -> bool:
    """
    Creates or replaces the table with an optimal schema based on the DataFrame.
    Args:
        df (pd.DataFrame): The DataFrame to analyze and create the table schema.
    Returns:
        bool: True if the table was created successfully, False otherwise.
    """
    try:
        thread_safe_print("Creating table with optimal schema...")
        engine = create_engine(
            connection_string
        )
       
       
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
 
def save_to_sql(df: pl.DataFrame,  connection_string: str) -> None:
    """
    Save a Polars DataFrame to SQL database using multithreading.
    Args:
        df (pl.DataFrame): The Polars DataFrame to save.
    Returns:
        None
    """
    try:
        start_time = time.time()
 
       
        thread_safe_print(f"Converting Polars DataFrame with {len(df)} rows and {len(df.columns)} columns to Pandas...")
       
        df = df.to_pandas()
        convert_time = time.time() - start_time
        thread_safe_print(f'DataFrame converted to Pandas in {convert_time:.2f} seconds')
 
 
        if not create_table_with_optimal_schema(df, connection_string):
            thread_safe_print("Failed to create table with optimal schema. Aborting.")
            return
       
       
        chunk_size = 1000
        max_workers = 8
 
        chunks: List = [df[i:i + chunk_size] for i in range(0, len(df), chunk_size)]
        thread_safe_print(f"Splitting DataFrame into {len(chunks)} chunks of size {chunk_size}")
       
       
        insertion_start = time.time()
        results = []
       
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_chunk = {
                executor.submit(insert_chunk, chunk, i + 1, connection_string): (chunk, i + 1)
                for i, chunk in enumerate(chunks)
            }
           
            thread_safe_print(f"\nStarting parallel processing with {max_workers} threads...")
           
            completed = 0
            failed = 0
            total_rows_processed = 0
           
            for future in as_completed(future_to_chunk):
                chunk, chunk_id = future_to_chunk[future]
               
                try:
                    result = future.result()
                    results.append(result)
                   
                    if result['status'] == 'success':
                        completed += 1
                        total_rows_processed += result['rows']
                        thread_safe_print(f"Chunk {chunk_id} completed successfully")
                    else:
                        failed += 1
                        thread_safe_print(f"Chunk {chunk_id} failed: {result.get('error', 'Unknown error')}")
                   
                except Exception as e:
                    failed += 1
                    thread_safe_print(f"Chunk {chunk_id} failed with exception: {e}")
                    results.append({
                        'chunk_id': chunk_id,
                        'rows': 0,
                        'time': 0,
                        'status': 'exception',
                        'error': str(e)
                    })
               
               
                total_processed = completed + failed
                progress = (total_processed / len(chunks)) * 100
       
       
        total_time = time.time() - start_time
        insertion_time = time.time() - insertion_start
       
        successful_chunks = [r for r in results if r['status'] == 'success']
        failed_chunks = [r for r in results if r['status'] in ['failed', 'exception']]
       
        avg_chunk_time = sum(r['time'] for r in successful_chunks) / len(successful_chunks) if successful_chunks else 0
       
        thread_safe_print(f"\n=== INSERTION SUMMARY ===")
        thread_safe_print(f"Total rows processed: {total_rows_processed}/{len(df)}")
        thread_safe_print(f"Total columns: {len(df.columns)}")
        thread_safe_print(f"Chunks completed: {completed}/{len(chunks)}")
        thread_safe_print(f"Chunks failed: {failed}")
        thread_safe_print(f"Success rate: {(completed/len(chunks)*100):.1f}%")
        thread_safe_print(f"Average chunk time: {avg_chunk_time:.2f} seconds")
        thread_safe_print(f"Total time: {total_time:.2f} seconds")
        thread_safe_print(f"Insertion time: {insertion_time:.2f} seconds")
   
        if failed_chunks:
            thread_safe_print(f"\n=== FAILED CHUNKS ===")
            for chunk in failed_chunks:
                thread_safe_print(f"Chunk {chunk['chunk_id']}: {chunk['status']}")
                if 'error' in chunk:
                    thread_safe_print(f"  Error: {chunk['error']}")
       
    except Exception as e:
        thread_safe_print(f"Error saving DataFrame to SQL: {e}")
        thread_safe_print(f"Error type: {type(e).__name__}")
        thread_safe_print(f"Error details: {str(e)}")
        return
 
def insert_chunk(chunk: pd.DataFrame, chunk_id: int, connection_string: str) -> dict:
    """
    Inserts a chunk of data using multithreading optimization
    Args:
        chunk (pd.DataFrame): The chunk of data to insert.
        chunk_id (int): The ID of the chunk for logging.
    Returns:
        dict: A dictionary with the result of the insertion.
    """
    chunk_start_time = time.time()
    thread_id = threading.current_thread().ident
   
    try:
        thread_safe_print(f"[Thread {thread_id}] [Chunk {chunk_id}] Starting insertion of {len(chunk)} rows...")
         
        engine = create_engine(
            connection_string,
            poolclass=NullPool,
            pool_pre_ping=False,
            pool_recycle=-1,
            connect_args={
                "timeout": 120,
                "autocommit": True
            }
        )
       
        with engine.connect() as connection:
           
            chunk.to_sql(
                TABLE,
                con=connection,
                if_exists='append',  
                index=False,
                method=None,
                chunksize=10
            )
           
            chunk_time = time.time() - chunk_start_time
            thread_safe_print(f"[Thread {thread_id}] [Chunk {chunk_id}] Successfully inserted {len(chunk)} rows in {chunk_time:.2f} seconds")
           
            return {
                'chunk_id': chunk_id,
                'rows': len(chunk),
                'time': chunk_time,
                'status': 'success',
                'thread_id': thread_id
            }
           
    except Exception as e:
        chunk_time = time.time() - chunk_start_time
        thread_safe_print(f"[Thread {thread_id}] [Chunk {chunk_id}] Error inserting chunk: {e}")
       
        return {
            'chunk_id': chunk_id,
            'rows': len(chunk),
            'time': chunk_time,
            'status': 'failed',
            'error': str(e),
            'thread_id': thread_id
        }
    finally:
        if 'engine' in locals():
            engine.dispose()
 
 
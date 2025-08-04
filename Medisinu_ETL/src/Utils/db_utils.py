import os
from logging import Logger
from typing import Optional, Tuple

from pyspark.sql import DataFrame as SparkDataFrame

def calculate_workers(task_type:str,logger: Optional[Logger] = None) -> int:
    """
    Function to calculate the number of workers based on the number of CPU cores.
    Returns:
        - int: The number of workers to use.
    """
    cpu_cores = os.cpu_count() or 4

    try:
        if task_type == "io_bound":
            return min(cpu_cores, 8)
        elif task_type == "cpu_bound":
            return min(cpu_cores, 4)
        else:
            raise ValueError("Invalid task type. Use 'io_bound' or 'cpu_bound'.")
    except Exception as e:
        if logger:
            logger.error(f"An error occurred while calculating workers: {e}")
        return 4

def estimate_row_size(df: SparkDataFrame, sample_fraction : float = 0.001,logger: Optional[Logger] = None) -> int:
    """
    Function to estimate the average size of a row in a Spark DataFrame.
    Args: 
        - df (SparkDataFrame): The DataFrame to estimate row size for.
        - sample_fraction (float): Fraction of the DataFrame to sample for estimation.
        - logger (Optional[Logger]): Logger instance for logging errors.
    Returns:
        - int: Estimated average size of a row in bytes.
    """
    try:
        schema = df.schema
        estimated_size = 0

        for field in schema:
            data_type = field.dataType.simpleString().lower()

            if 'string' in data_type:
                estimated_size += 100
            elif 'int' in data_type:
                estimated_size += 4
            elif 'int' in data_type or 'bigint' in data_type:
                estimated_size += 8
            elif 'float' in data_type or 'double' in data_type:
                estimated_size += 8
            elif 'boolean' in data_type:
                estimated_size += 1
            elif 'date' in data_type or 'timestamp' in data_type:
                estimated_size += 8
            elif 'decimal' in data_type:
                estimated_size += 16
            else:
                estimated_size += 50

            logger.info(f"Estimated size for field '{field.name}' of type '{data_type}': {estimated_size} bytes") if logger else None

        try:
            total_rows = df.count()

            if total_rows > 1000:
                sample_size = max(int(total_rows * sample_fraction), 100)
                sample_df = df.limit(sample_size)


                sample_data = sample_df.collect()

                if sample_data:
                    pass
        
        except Exception as e:
            if logger:
                logger.error(f"Error collecting sample data: {e}")
            return estimated_size
        
        estimated_size = int(estimated_size * 1.2)

        return max(estimated_size, 50)
        

    except Exception as e:
        if logger:
            logger.error(f"Error estimating row size: {e}")
        return 1024
            
def calculate_optimal_partition(num_rows: int, estimated_row_size: int, task_type: str, available_cores: int) -> dict:
    """
    Function to calculate the optimal number of partitions based on the number of rows, estimated row size, task type, and number of workers.
    
    Args:
        - num_rows (int): Number of rows in the DataFrame.
        - estimated_row_size (int): Estimated size of a row in bytes.
        - task_type (str): Type of task, either "io_bound" or "cpu_bound".
        - available_cores (int): Number of available CPU cores.

    Returns:
        - dict: A dictionary containing the optimal number of partitions and other related information.
    """

    total_data_size_mb = (num_rows * estimated_row_size) / (1024 * 1024)

    if task_type == "io_bound":

        target_partition_size_mb = 128 #mb per partition
        target_partitions = max(
            int(total_data_size_mb / target_partition_size_mb),
            available_cores
        )
    else:
        target_partition_size_mb = 64
        target_partitions = max(
            int(total_data_size_mb / target_partition_size_mb),
            available_cores * 2
        )


    target_partitions = min(target_partitions, num_rows // 1000)
    target_partitions = max(target_partitions, 1)

    chunk_size = max(1, num_rows // target_partitions)

    return {
        "optimal_partitions": target_partitions,
        "chunk_size": chunk_size,
        "target_partition_size_mb" : target_partition_size_mb,
        "estimated_partition_size_mb": total_data_size_mb / target_partitions,
    }




def coordinator(df : SparkDataFrame, task_type: str, logger : Optional[Logger] = None) -> Tuple[int, int, int, int]:
    """
    Function to determine the number of workers, number of chunks, chunk size, and partitioning based on the DataFrame and task type.
    Args:
        - df (SparkDataFrame): The DataFrame to be processed.
        - task_type (str): The type of task, either "io_bound" or "cpu_bound".

    Returns:
        - tuple: A tuple containing the number of workers, number of chunks, chunk size, and partitioning.
    """
    try:
        workers = calculate_workers(task_type, logger)
        num_rows = df.count()
        current_partitions = df.rdd.getNumPartitions()

        if num_rows == 0:
            return {
                "workers": workers,
                "num_chunks": 1,
                "chunk_size": 0,
                "current_partitions": current_partitions,
                "optimal_partitions": 1,
                "total_data_size":0,
                "estimated_row_size": 0,
                "requires_repartition": False,
                "recommendation":"DataFrame is empty, no processing required."
            }
        
        estimated_row_size = estimate_row_size(df,logger)
        total_data_size = (num_rows * estimated_row_size) / (1024 * 1024)


        partition_config = calculate_optimal_partition(
            num_rows=num_rows,
            estimated_row_size=estimated_row_size,
            task_type=task_type,
            available_cores = os.cpu_count() or 4,
        )

        optimal_partitions = partition_config["optimal_partitions"]
        chunk_size = partition_config["chunk_size"]

        requires_repartition = abs(current_partitions - optimal_partitions) > 1

        if total_data_size < 10:
            recommendation = "DataFrame is small, no repartitioning required."
        elif current_partitions > optimal_partitions * 2:
            recommendation = "DataFrame is too partitioned, consider reducing partitions."
        elif current_partitions < optimal_partitions // 2:
            recommendation = "DataFrame is under-partitioned, consider increasing partitions."
        else:
            recommendation = "DataFrame is well partitioned, no changes needed."

        return {
            "workers": workers,
            "num_chunks":optimal_partitions,
            "chunk_size": chunk_size,
            "current_partitions": current_partitions,
            "optimal_partitions": optimal_partitions,
            "total_data_size": round(total_data_size, 2),
            "estimated_row_size": estimated_row_size,
            "requires_repartition": requires_repartition,
            "taget_partition_size_mb": partition_config["target_partition_size_mb"],
            "estimated_partition_size_mb": round(partition_config["estimated_partition_size_mb"], 2),
            "recommendation": recommendation,
            "task_type": task_type
        }
    except Exception as e:
        if logger:
            logger.error(f"Error in coordinator function: {e}")
        return {
            "workers": 4,
            "num_chunks": 1,
            "chunk_size": 0,
            "current_partitions": 1,
            "optimal_partitions": 1,
            "total_data_size": 0,
            "estimated_row_size": 0,
            "requires_repartition": False,
            "recommendation": "Error occurred, using default values.",
            "error": str(e)
        }


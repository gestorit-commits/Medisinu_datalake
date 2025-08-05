from dataclasses import dataclass
from enum import Enum
import logging
import time
import traceback
from typing import List, Dict, Any, Optional, Callable


from pyspark.sql import DataFrame as SparkDataFrame


class ExecutionStatus(Enum):
    """
    Enum to represent the status of an execution.
    """
    SUCCESS = "success"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed" 

@dataclass
class ExecutionResult:
    """
    Dataclass to hold the result of an execution.
    """
    status: ExecutionStatus
    processed_rows : int
    execution_time: float
    partition_processed: int
    failed_partitions: List[int]
    error_message: List[str]
    success_rate: float
    throughput: float #Files per second
    metadata: Dict[str,Any]

@dataclass
class SparkExecutionConfiguration:
    """
    Dataclass to hold the Spark execution configuration.
    """
    batch_size: int
    max_retries: int
    enable_caching: bool
    enable_checkpointing: bool
    error_threshold:float
    partition_processing_timeout : float

    @classmethod
    def from_coordinator_config(cls, config: Dict[str, Any]):
        """
        Create a SparkExecutionConfiguration from a coordinator configuration dictionary.
        """
        data_size_mb = config.get("total_data_size_mb", 0)
        return cls(
            batch_size=config.get("chunk_size", 1000),
            max_retries=3,
            enable_caching=data_size_mb > 500,
            enable_checkpointing=data_size_mb > 2000,
            error_threshold= 0.05,
            partition_processing_timeout=300.0
        )
    

class SparkNativeExecutor:
    """
    Class to handle Spark native execution.
    Optimized for performance
    """
    def __init__(self, coordinator_config: Dict[str, Any],  
                execution_config: Optional[SparkExecutionConfiguration] = None):
        """
        Initializes the Spark Native Executor 
        Args:
            - coordinator_config (Dict[str, Any]): Configuration dictionary from the coordinator.
            - execution_config (Optional[SparkExecutionConfiguration]): Optional execution configuration.
        """
        self.config = coordinator_config  
        self.execution_config = execution_config or SparkExecutionConfiguration.from_coordinator_config(coordinator_config)
        self.logger = self.setup_logger()

        self.stats = {
            'total_execution': 0,
            'successful_executions': 0,
            'total_rows_processed': 0,
            'total_execution_time': 0.0  
        }  

    def setup_logger(self):
        """
        Sets up the logger for thr Spark Native Executor.
        Returns:
            Logger: Configured logger instance.
        """

        logger = logging.getLogger(f"SparkNativeExecutor_id{self}")
        logger.setLevel(logging.INFO)

        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            ) 
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger

    def analyze_partition_results(self, partition_results: List[Dict], execution_time: float) -> ExecutionResult:
        """
        Analyzes the partition results and returns an ExecutionResult.
        """
        return self._analyze_execution_result(partition_results, execution_time)
    
    def process_dataframe(
        self,
        df:SparkDataFrame,
        processing_function: Callable,
        collect_results: bool = False,
        **kwargs: Any) -> ExecutionResult:
        """
        Processes a Spark DataFrame using the provided processing function.
        Args: 
            - df (SparkDataFrame): The DataFrame to be processed.
            - processing_function (Callable): The function to process the DataFrame.
            - collect_results (bool): Whether to collect results to the driver.
            - **kwargs (Any): Additional keyword arguments for the processing function.
        Returns:
            - ExecutionResult: The result of the execution.
        """
        self.logger.info("--Starting DataFrame processing--")
        self.logger.info(f"DataFrame info - Partitions: {df.rdd.getNumPartitions()}, "
                        f"Estimated rows: {self.config.get('chunk_size', 'unknown') * self.config.get('optimal_partitions', 1)}")
        
        start_time = time.time()
        self.stats['total_execution'] += 1

        try:
            optimized_df = self._optimize_dataframe_partitions(df)

            if self.execution_config.enable_caching:
                optimized_df.cache()
                self.logger.info("DataFrame cached for performance optimization.")

            if self.execution_config.enable_checkpointing:
                optimized_df.checkpoint()
                self.logger.info("DataFrame checkpointed for fault tolerance.")
            
            def safe_partition_processor(partition_iter):
                """
                Wrapper function to handle partition processing with error handling.
                """
                partition_data = list(partition_iter)
                if not partition_data:
                    return [{'status': 'empty', 'processed_rows': 0, 'partition_id': -1}]
                
                partition_id = hash(str(partition_data[0])) % 10000

                for attempt in range(self.execution_config.max_retries):
                    try:
                        result = processing_function(partition_data, **kwargs)

                        return [{
                            'status': 'success',
                            'processed_rows': len(partition_data),
                            'partition_id': partition_id,
                            'attempt':attempt + 1,
                            'result': result if collect_results else None
                        }]
                    
                    except Exception as e:
                        error_msg = f"Partition {partition_id}, Attempt {attempt + 1}: {str(e)}"

                        if attempt == self.execution_config.max_retries -1:
                            return [{
                                'status': 'failed',
                                'processed_rows': 0,
                                'partition_id': partition_id,
                                'error_message': error_msg,
                                'attempt': attempt + 1
                            }]
                        else:
                            self.logger.warning(error_msg)
                            time.sleep(2 ** attempt)
                            continue
                return [{
                    'status': 'failed',
                    'processed_rows': 0,
                    'partition_id': partition_id,
                    'error_message': "Max retries exceeded"
                }]
            
            self.logger.info("Processing DataFrame partitions...")

            if collect_results:
                partition_results = optimized_df.rdd.mapPartitions(safe_partition_processor).collect()
            else:
                optimized_df.rdd.mapPartitions(safe_partition_processor).count()
                partition_results = [
                    {
                        'status':'executed',
                        'processed_rows': 0,
                    }
                ]

            execution_time = time.time() - start_time
            analysis = self.analyze_partition_results(partition_results, execution_time)


            self._update_global_stats(analysis)

            self._log_execution_summary(analysis)

            return analysis
        
        except Exception as e:
            execution_time = time.time() - start_time
            error_msg = f"Critical error during DataFrame processing: {str(e)}"
            self.logger.error(error_msg)

            return ExecutionResult(
                status=ExecutionStatus.FAILED,
                processed_rows=0,
                execution_time=execution_time,
                partition_processed=0,
                failed_partitions=[],
                error_message=[error_msg],
                success_rate=0.0,
                throughput=0.0,
                metadata={
                    'error_type': 'critical_failure',
                    'error_traceback':traceback.format_exc(),
                    'config': self.config
                }
            )

    def _optimize_dataframe_partitions(self, df: SparkDataFrame) -> SparkDataFrame:
        """
        Optimizes the DataFrame partitions based on the coordinator configuration.
        Args:
            - df (SparkDataFrame): The DataFrame to be optimized.
        Returns:
            - SparkDataFrame: The optimized DataFrame.
        """

        current_partitions = df.rdd.getNumPartitions()
        optimal_partitions = self.config.get("optimal_partitions", current_partitions)

        if not self.config.get('require_repartition', False):
            self.logger.info("Repartitioning not required based on configuration.")
            return df
        
        if optimal_partitions < current_partitions:
            self.logger.info(f"Repartitioning DataFrame from {current_partitions} to {optimal_partitions} partitions.")
            return df.repartition(optimal_partitions)
        
        elif optimal_partitions > current_partitions:
            self.logger.info(f"Coalescing DataFrame from {current_partitions} to {optimal_partitions} partitions.")
            return df.coalesce(optimal_partitions)
        else:
            return df
        
    def _analyze_execution_result(self, partition_results: List[Dict],
                                  execution_time: float) -> ExecutionResult:
        """
        Analyzes the partition results and returns an ExecutionResult.
        """
        if not partition_results:
            return ExecutionResult(
                status=ExecutionStatus.FAILED,
                processed_rows=0,
                execution_time=execution_time,
                partition_processed=0,
                failed_partitions=[],
                error_message=["No partitions processed."],
                success_rate=0.0,
                throughput=0.0,
                metadata={'anaysis_error':'Empty_results'}
            )
        
        successful_partitions = [ r for r in partition_results if r['status'] == 'success']
        failed_partitions = [ r for r in partition_results if r['status'] == 'failed']
        empty_partitions = [ r for r in partition_results if r['status'] == 'empty']

        total_partitions = len(partition_results)
        successful_count = len(successful_partitions)
        failed_count = len(failed_partitions)

        total_processed_rows = sum(r.get('processed_rows',0) for r in partition_results)
        succes_rate = len(successful_partitions) / total_partitions if total_partitions > 0 else 0.0
        throughput = total_processed_rows / execution_time if execution_time > 0 else 0

        error_mesage = []
        failed_partitions_ids = []

        for result in failed_partitions:
            if result.get('error_message'):
                error_mesage.append(result['error_messageAS'])
            if result.get('partition_id') is not None:
                failed_partitions_ids.append(result['partition_id'])

        error_rate = failed_count / total_partitions if total_partitions > 0 else 0

        if error_rate > self.execution_config.error_threshold:
            final_status = ExecutionStatus.FAILED
        elif successful_count == total_partitions:
            final_status = ExecutionStatus.SUCCESS
        else:
            final_status = ExecutionStatus.COMPLETED

        return ExecutionResult(
            status=final_status,
            processed_rows=total_processed_rows,
            execution_time=execution_time,
            partition_processed=successful_count,
            failed_partitions=failed_partitions_ids,
            error_message=error_mesage,
            success_rate=succes_rate,
            throughput=throughput,
            metadata={
                'total_partitions': total_partitions,
                'successful_partitions': successful_count,
                'failed_partitions': failed_count,
                'empty_partitions': len(empty_partitions),
                'error_rate': error_rate,
                'error_threshold': self.execution_config.error_threshold,
                'cache_enabled': self.execution_config.enable_caching,
                'checkpoint_enabled': self.execution_config.enable_checkpointing,
                'config': self.config
            }
        )
    
    def _update_global_stats(self, result: ExecutionResult):
        """UPdate global statistics based on the execution result."""
        if result.status == ExecutionStatus.COMPLETED:
            self.stats['successful_executions'] += 1
        
        self.stats['total_rows_processed'] += result.processed_rows
        self.stats['total_execution_time'] += result.execution_time
    
    def _log_execution_summary(self, result: ExecutionResult):
        """Log report"""
        self.logger.info("=== Execution Summary ===")
        self.logger.info(f"Status: {result.status.value}")
        self.logger.info(f"Processed Rows: {result.processed_rows:,}")
        self.logger.info(f"Execution Time: {result.execution_time:.2f} seconds")
        self.logger.info(f"Throughput: {result.throughput:,.0f} rows/second")
        self.logger.info(f"Success Rate: {result.success_rate:.1%}")
        
        if result.failed_partitions:
            self.logger.warning(f"Failed Partitions: {len(result.failed_partitions)}")
        
        if result.error_message:
            self.logger.warning(f"Errors encountered: {len(result.error_message)}")
            for i, error in enumerate(result.error_message[:3], 1):
                self.logger.warning(f"  Error {i}: {error}")
    
    def get_executor_stats(self) -> Dict[str, Any]:
        """Returns the current statistics of the executor."""
        avg_throughput = (self.stats['total_rows_processed'] / self.stats['total_execution_time'] 
                         if self.stats['total_execution_time'] > 0 else 0)
        
        success_rate = (self.stats['successful_executions'] / self.stats['total_executions'] 
                       if self.stats['total_executions'] > 0 else 0)
        
        return {
            'total_executions': self.stats['total_executions'],
            'successful_executions': self.stats['successful_executions'],
            'success_rate': success_rate,
            'total_rows_processed': self.stats['total_rows_processed'],
            'total_execution_time': self.stats['total_execution_time'],
            'average_throughput': avg_throughput,
        }
      
    def print_execution_result(result: ExecutionResult):
        """Print the execution result in a readable format."""
        print("\n" + "="*70)
        print("SPARK NATIVE EXECUTION RESULT")
        print("="*70)
        
        # Status and performance metrics
        status_color = "T" if result.status == ExecutionStatus.COMPLETED else "F"
        print(f"Status: {status_color} {result.status.value.upper()}")
        print(f"Processed Rows: {result.processed_rows:,}")
        print(f"Execution Time: {result.execution_time:.2f} seconds")
        print(f"Throughput: {result.throughput:,.0f} rows/second")
        print(f"Success Rate: {result.success_rate:.1%}")
        print(f"Partitions Processed: {result.partitions_processed}")
        
        # Partition information
        total_partitions = result.metadata.get('total_partitions', 0)
        if total_partitions > 0:
            print(f"Total Partitions: {total_partitions}")
            
            failed_count = result.metadata.get('failed_partitions', 0)
            if failed_count > 0:
                print(f"Failed Partitions: {failed_count}")
        
       
        if result.error_messages:
            print(f"\nErrors ({len(result.error_messages)}):")
            for i, error in enumerate(result.error_messages[:5], 1):  
                print(f"  {i}. {error}")
            if len(result.error_messages) > 5:
                print(f"  ... and {len(result.error_messages) - 5} more errors")
        
        
        if result.metadata:
            print(f"\nConfiguration:")
            print(f"  Caching: {'Enabled' if result.metadata.get('caching_enabled') else 'Disabled'}")
            print(f"  Checkpointing: {'Enabled' if result.metadata.get('checkpointing_enabled') else 'Disabled'}")
            print(f"  Error Threshold: {result.metadata.get('error_threshold', 0):.1%}")
        
        print("="*70 + "\n")    

def example_row_counter(partition_data, **kwargs):
    """Ejemplo: Contar filas en cada partición."""
    return len(partition_data)






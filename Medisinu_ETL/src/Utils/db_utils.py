import os
  
def calculate_workers(task_type:str) -> int:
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
        print(f"An error occurred while calculating workers: {e}")
        return 4


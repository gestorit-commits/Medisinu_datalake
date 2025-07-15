import glob
from polars import DataFrame
from configuration.paths import DATA_PATH

def process_files() -> DataFrame:
    """
    Grab all the excel files in a directory, and concatenate them into a single DataFrame.
    Args: 
        None
    Returns:
        DataFrame: A Polars DataFrame containing all the data from the excel files.
    """
    
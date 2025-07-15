import glob
import polars as pl
from src.configuration.paths import DATA_PATH
from concurrent.futures import ThreadPoolExecutor
from src.data.data_extraction import read_file
 
def process_files() -> pl.DataFrame:
    """
    Grab all the excel files in a directory, and concatenate them into a single DataFrame.
    Args:
        None
    Returns:
        DataFrame: A Polars DataFrame containing all the data from the excel files.
    """
 
    all_files = []
 
    for file in glob.glob(f"{DATA_PATH}/*.xlsx"):
        all_files.append(file)
 
    print(f"Found {len(all_files)} files to process")
 
    with ThreadPoolExecutor() as executor:
        dfs = list(executor.map(read_file, all_files))
 
   
    dfs = [df for df in dfs if not df.is_empty()]
   
    if not dfs:
        print("No valid DataFrames found")
        return pl.DataFrame()
 
    try:
       
        result_df = pl.concat(dfs, how='vertical_relaxed')
        print(f"Successfully concatenated {len(dfs)} DataFrames")
        print(f"Final DataFrame shape: {result_df.shape}")
        return result_df
       
    except Exception as e:
        print(f"Error concatenating DataFrames: {e}")
 
        standardized_dfs = []
        for df in dfs:
           
            df_str = df.with_columns([
                pl.col(col).cast(pl.Utf8) for col in df.columns
            ])
            standardized_dfs.append(df_str)
       
        result_df = pl.concat(standardized_dfs, how='vertical')
        print(f"Successfully concatenated {len(standardized_dfs)} DataFrames using string conversion")
        print(f"Final DataFrame shape: {result_df.shape}")
        return result_df
 
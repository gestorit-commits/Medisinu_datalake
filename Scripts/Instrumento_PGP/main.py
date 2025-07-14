from Project.dispatcher.main_extractor import extract_excels
from Project.data.transformation import data_transformation
from Project.database.dbUtilities import save_to_sql, obtain_db_df
from Project.data.synchronization import sync_database
import time

if __name__ == '__main__':
    start_time = time.time()
    df = extract_excels()
    df = data_transformation(df)
    end_time = time.time()
    #df.write_parquet("script1.parquet")
    print(f"Execution time: {end_time - start_time} seconds")
    sync_database(df, obtain_db_df())

    #Save to database - Enable this to save data into the database
    #df = save_to_sql(df)
    #print("Data saved to database successfully.")
import pandas as pd
import pyarrow as pa
import time
from src.config.consts import EXCEL_FILES, COLUMN_CONFIGS, FINAL_COLUMNS
from src.data.loader import load_excel_file, standardize_columns
from src.data.processor import add_event_type, map_months_and_year
from src.utils.sql_save import save_to_sql, show_sql_tables
from src.data.synchronizer import synchronize_data
 
def main():
    start_time = time.time()
   
    df_final = pd.DataFrame(columns=FINAL_COLUMNS)
   
    for file_name, event_type in EXCEL_FILES.items():
        # Cargar datos
        dfs = load_excel_file(
            file_name,
            sheets=['AC', 'AM', 'AP'],
            ac_ap_cols=COLUMN_CONFIGS['ap_ac_cols'],
            am_cols=COLUMN_CONFIGS['am_cols']
        )
       
       
        dfs = standardize_columns(dfs, COLUMN_CONFIGS['am_cols_names'])
       
       
        dfs = add_event_type(dfs, event_type)
       
       
        for df in dfs.values():
            processed_df = map_months_and_year(df)
            df_final = pd.concat([df_final, processed_df], ignore_index=True)
   
   
    df_final = df_final.groupby(['MES', 'CUP', 'ANIO', 'EVENTO']).size().reset_index(name='total')
 
    end_time = time.time()
    print(f'Time: {end_time - start_time}')
 
    print('Dataframe extracted and processed successfully.')
 
    print('Insert 1 if you want to save the dataframe to SQL, or 2 to syncronize with the database:')
    user_input = input()
    if user_input == '1':
        save_to_sql(df_final)
    elif user_input == '2':
        df_db = show_sql_tables()
        synchronize_data(df_final, df_db[['MES', 'CUP', 'ANIO', 'EVENTO','total']])
 
    # Save to SQL database
    #save_to_sql(df_final)
 
if __name__ == '__main__':
    main()
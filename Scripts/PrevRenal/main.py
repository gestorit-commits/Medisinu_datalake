from src.processor.file_processor import process_files
from src.data.db_insertion import save_to_sql
 
 
 
def main():
 
    print("Loading data...")
   
   
 
    df = process_files()  
    print(f"Data loaded successfully. Shape: {df.shape}")
 
    save_to_sql(df)
 
if __name__ == '__main__':
    main()
 
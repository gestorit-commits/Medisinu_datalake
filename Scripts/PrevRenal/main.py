from src.processor.file_processor import process_files
if __name__ == '__main__':
    df = process_files()
 
 
    #Testing
    df.write_parquet('data_final.parquet')
 
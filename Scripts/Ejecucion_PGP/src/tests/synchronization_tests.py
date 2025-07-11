import unittest
import pandas as pd

class SyncTests(unittest.TestCase):
    
    def setUp(self):
        
        from configuration import df_1, df_2
        
        self.df_1 = df_1.copy()
        self.df_2 = df_2.copy()
    
    def test_difference_in_equal_dfs(self):
        from src.data.synchronizer import synchronize_data
        
        dir_difference = synchronize_data(self.df_1, self.df_2)
        
        self.assertTrue(dir_difference['update'].empty, "DataFrames should be equal")
        self.assertTrue(dir_difference['insert'].empty, "DataFrames should be equal")
        self.assertTrue(dir_difference['delete'].empty, "DataFrames should be equal")
    
    def test_difference_in_update_dfs(self):
        from src.data.synchronizer import synchronize_data
        
        
        self.df_2['total'] = self.df_2['total'] + 100
        
        dir_difference = synchronize_data(self.df_1, self.df_2)
        
        self.assertFalse(dir_difference['update'].empty, "Should have updates")
        self.assertTrue(dir_difference['insert'].empty, "Should not have insertions")
        self.assertTrue(dir_difference['delete'].empty, "Should not have deletions")
    
    def test_deleted_data_in_excel(self):
        from src.data.synchronizer import synchronize_data
        
        
        self.df_2 = pd.concat([self.df_2, pd.DataFrame([{
            'MES': 'Marzo',
            'CUP': '12345678',
            'ANIO': 2023,
            'ID': 4,
            'EVENTO': 'Evento4',
            'total': 400
        }])], ignore_index=True)
        
        dir_difference = synchronize_data(self.df_1, self.df_2)
        
        self.assertTrue(dir_difference['update'].empty, "Should not have updates")
        self.assertTrue(dir_difference['insert'].empty, "Should not have insertions")
        self.assertFalse(dir_difference['delete'].empty, "Should have deletions")
    
    def test_inserted_data_in_excel(self):
        from src.data.synchronizer import synchronize_data
        
        
        self.df_1 = pd.concat([self.df_1, pd.DataFrame([{
            'MES': 'Abril',
            'CUP': '437894378',
            'ANIO': 2023,
            'ID': 473874983,
            'EVENTO': 'Evento5',
            'total': 500
        }])], ignore_index=True)
        
        dir_difference = synchronize_data(self.df_1, self.df_2)
        
        self.assertTrue(dir_difference['update'].empty, "Should not have updates")
        self.assertFalse(dir_difference['insert'].empty, "Should have insertions")
        self.assertTrue(dir_difference['delete'].empty, "Should not have deletions")
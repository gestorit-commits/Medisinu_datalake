import unittest
import polars as pl
import sys
import os
 
 
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
 
from configuration import TABLE, df_1, df_2, df_3, data, engine
from data.synchronization import sync_database
 
 
class SyncTest(unittest.TestCase):
 
    def setUp(self):
        #data.write_database(TABLE, engine, if_table_exists='append')
        self.df_1 = df_1.clone()
        self.df_2 = df_2.clone()
        return super().setUp()
 
    def test_difference_in_equal(self):
 
        insert_count, delete_count, common_count = sync_database(self.df_1, self.df_2)
 
        self.assertTrue(insert_count == 0, "There should be no rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")
 
   
    def test_difference_in_insert(self):
 
        new_df_1 = self.df_1.vstack(df_3)
 
 
        insert_count, delete_count, common_count = sync_database(new_df_1, self.df_2)
 
        self.assertTrue(insert_count != 0, "There should be rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")
 
    def test_difference_in_delete(self):
        self.df_1 = self.df_1.head(2)
 
        insert_count, delete_count, common_count = sync_database(self.df_1, self.df_2)
        self.assertTrue(insert_count == 0, "There should be rows to insert.")
        self.assertTrue(delete_count != 0, "There should be rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")
 
    def test_difference_in_update(self):
       
       
        self.df_1 = self.df_1.with_columns([
           
            pl.when(pl.arange(0, self.df_1.height) == 0)
            .then(pl.lit("Updated 2"))
            .otherwise(pl.col("Paciente"))
            .alias("Paciente"),
           
           
            pl.when(pl.arange(0, self.df_1.height) == 1)
            .then(pl.lit("Dr. Nuevo Especialista"))
            .otherwise(pl.col("Profesional"))
            .alias("Profesional"),
           
           
            pl.when(pl.arange(0, self.df_1.height) == 0)
            .then(pl.lit("Atendido"))
            .otherwise(pl.col("Estado"))
            .alias("Estado"),
           
           
            pl.when(pl.arange(0, self.df_1.height) == 1)
            .then(pl.lit(45))
            .otherwise(pl.col("Edad"))
            .alias("Edad"),
           
           
            pl.when(pl.arange(0, self.df_1.height) == 0)
            .then(pl.lit("3001234567"))
            .otherwise(pl.col("Telefono"))
            .alias("Telefono")
        ])
 
        insert_count, delete_count, common_count = sync_database(self.df_1, self.df_2)
 
        self.assertTrue(insert_count == 0, "There should be no rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common (same IDs).")
 
 
 
 
 
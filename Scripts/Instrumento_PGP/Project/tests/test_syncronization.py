import unittest
import polars as pl
import sys
import os


sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from configuration import df_1, df_2
from data.synchronization import sync_database



class SyncTest(unittest.TestCase):

    def setUp(self):
        self.df_1 = df_1.clone()
        self.df_2 = df_2.clone()
        return super().setUp()

    def test_difference_in_equal(self):

        insert_count, delete_count, common_count = sync_database(self.df_1, self.df_2)

        self.assertTrue(insert_count == 0, "There should be no rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")

    
    def test_difference_in_insert(self):
        new_df_1 = self.df_1.vstack(pl.DataFrame({"ID": [5], "NAME": ["New"], "VALUE": [100]}))


        insert_count, delete_count, common_count = sync_database(new_df_1, self.df_2)

        self.assertTrue(insert_count != 0, "There should be rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")

    def test_difference_in_delete(self):
        new_df_2  = self.df_2.vstack(pl.DataFrame({"ID": [5], "NAME": ["New"], "VALUE": [100]}))

        insert_count, delete_count, common_count = sync_database(self.df_1, new_df_2)
        self.assertTrue(insert_count == 0, "There should be rows to insert.")
        self.assertTrue(delete_count != 0, "There should be rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common.")

    def test_difference_in_update(self):

        self.df_1 = self.df_1.with_columns(
            pl.when(pl.col("ID") == 1)
                .then(pl.lit("Updated"))
                .otherwise(pl.col("NAME"))
                .alias("NAME")
        )

        insert_count, delete_count, common_count = sync_database(self.df_1, self.df_2)

        self.assertTrue(insert_count == 0, "There should be no rows to insert.")
        self.assertTrue(delete_count == 0, "There should be no rows to delete.")
        self.assertTrue(common_count == len(self.df_1), "All rows should be common (same IDs).")








import unittest

class DatabaseTests(unittest.TestCase):

    def test_variable_environments_exists(self):
        import os
        required_vars = ['SERVER','USER','PASSWORD','DATABASE','TABLE']
        for var in required_vars:
            self.assertIn(var, os.environ, f"Environment variables {var} is not set or found")
        

    def test_connection(self):
        from src.utils.sql_save import connection_string
        from sqlalchemy import create_engine, text

        try:
            engine = create_engine(connection_string)
            with engine.connect() as connection:
                result = connection.execute(text("SELECT 1"))
                value = result.scalar()
            self.assertEqual(value, 1, "Database connection failed")
        except Exception as e:
            self.fail(f"Database connection failed: {e}")
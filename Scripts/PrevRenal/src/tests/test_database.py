import unittest
from sqlalchemy import create_engine, text
import sqlalchemy
from src.data.db_insertion import connection_string
 
 
 
class DatabaseConnectionTest(unittest.TestCase):
 
    def setUp(self):
        self.engine = create_engine(connection_string)
 
    def test_connection(self):
        """
        Tests if the database connection can be established and a simple query can be executed.
        """
 
        try:
            with self.engine.connect() as connection:
                result = connection.execute(text("SELECT 1"))
                self.assertEqual(result.scalar(), 1)
                print("Conexión exitosa!")
        except sqlalchemy.exc.SQLAlchemyError as e:
            self.fail(f"Error al conectar a la base de datos: {e}")
 
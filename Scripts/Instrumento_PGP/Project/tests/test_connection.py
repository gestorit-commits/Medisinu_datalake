import sqlalchemy
from sqlalchemy import text
import unittest
from configuration import engine


class DatabaseConnectionTest(unittest.TestCase):

    def test_connection(self):

        try:
            with engine.connect() as connection:
                result = connection.execute(text("SELECT 1"))
                self.assertEqual(result.scalar(), 1)
                print("Conexión exitosa!")
        except sqlalchemy.exc.SQLAlchemyError as e:
            self.fail(f"Error al conectar a la base de datos: {e}")


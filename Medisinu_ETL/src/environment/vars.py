import os
from dotenv import load_dotenv
from pathlib import Path
import subprocess

print("Configuring environment for Docker")


possible_env_paths = [
    Path('/opt/medisinu_etl/.env'),    
    Path(__file__).parent.parent.parent / '.env'  
]

env_path = None
for path in possible_env_paths:
    if path.exists():
        env_path = path
        break

if not env_path:
    raise FileNotFoundError("Dotenv file not found in expected locations.")

print(f"Loading variables from : {env_path}")
load_dotenv(dotenv_path=env_path)


def find_java_home():
    """
    Finds the JAVA_HOME path by checking common locations and environment variables.
    """
    possible_java_paths = [
        "/usr/lib/jvm/java-11-openjdk-amd64",  
        "/usr/local/openjdk-11",
        "/usr/lib/jvm/default-java",
        "/opt/java/openjdk",
        "/usr/lib/jvm/java-11-openjdk",
        "/usr/lib/jvm/java-1.11.0-openjdk-amd64"
    ]
    
    
    try:
        result = subprocess.run(['whereis', 'java'], capture_output=True, text=True)
        if result.returncode == 0:
            java_paths = result.stdout.strip().split()[1:]  # Skip "java:"
            for path in java_paths:
                if '/bin/java' in path:
                    potential_java_home = path.replace('/bin/java', '')
                    if os.path.exists(potential_java_home):
                        return potential_java_home
    except:
        pass
    
    
    for path in possible_java_paths:
        if os.path.exists(path) and os.path.exists(os.path.join(path, 'bin', 'java')):
            return path
    
    
    system_java_home = os.environ.get('JAVA_HOME')
    if system_java_home and os.path.exists(system_java_home):
        return system_java_home
    
    return None

JAVA_HOME = find_java_home()
print(f"Java detected at: {JAVA_HOME}")

# GOMEDYSIS DATABASE CONFIGURATION
ACCOUNT = os.getenv("ACCOUNT_NAME")
KEY = os.getenv("KEY")

GOM_URL = os.getenv("GOM_URL")

# SQL Server Database Configuration
DB_HOST = os.getenv("GOM_HOST")
DB_USER = os.getenv("GOM_USER")
DB_PASSWORD = os.getenv("GOM_PASSWORD")
DB_DRIVER = os.getenv("GOM_DRIVER")
DB_PORT = os.getenv("GOM_PORT", "1433")
DB_DATABASE = os.getenv("GOM_DATABASE")  

EJECUCION_PGP_TABLE = os.getenv("EJECUCION_TABLE")



# Gomedisys JDBC Properties
GOM_PROPERTIES = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": DB_DRIVER
}


# Ejecucion_PGP_DataSource
PGP_EJECUTION_DATA_SOURCE = Path("/opt/medisinu_etl/data/excels/Ejecucion")
PGP_INSTRUMENTO_DATA_SOURCE = [
    Path("/opt/medisinu_etl/data/excels/Instrumento/Cordoba"),
    Path("/opt/medisinu_etl/data/excels/Instrumento/Sucre")
]
def get_jdbc_url(database_name=None):
    """
    Builds the JDBC URL for SQL Server.

    Args:
        database_name (str, optional): Name of the database. If not specified, uses the default.

    Returns:
        str: Complete JDBC URL
    """
    db_name = database_name or DB_DATABASE
    
    if not all([DB_HOST, DB_USER, DB_PASSWORD]):
        raise EnvironmentError("Database environment variables are not set correctly")
    
    
    jdbc_url = f"jdbc:sqlserver://{DB_HOST}:{DB_PORT};databaseName={db_name}"
    
    return jdbc_url

def get_database_config(database_name=None):
    """
    Returns the database configuration for Spark JDBC connection.
    
    Args:
        database_name (str, optional): Name of the database to connect to. If not provided, uses the default database.
        
    Returns:
        dict: Dictionary with URL and properties for Spark JDBC
    """
    url = os.getenv("GOM_URL")
    return {
        "url": url,
        "properties": GOM_PROPERTIES
    }

def get_blob_url():
    """Returns the URL from Blob Storage
    Returns:
        str: Blob Storage URL
    """
    return os.getenv("BLOB_URL")

def ensure_environment():
    """
    Ensure that the environment variables are set.
    """
    if not ACCOUNT or not KEY or not GOM_URL:
        raise EnvironmentError(f"Environment variables ACCOUNT and KEY must be set. PATH: {env_path}")
    else:
        return ACCOUNT, KEY, GOM_URL
    
def med_environment():
    """
    Returns the database connection parameters for Medisinu ETL.
    
    Returns:
        tuple: HOST, USER, PASSWORD, DATABASE, DRIVER
    """
    DB_HOST = os.getenv("MED_HOST")
    DB_USER = os.getenv("MED_USER")
    DB_PASSWORD = os.getenv("MED_PASSWORD")
    DB_DATABASE = os.getenv("MED_DATABASE")
    DB_DRIVER = os.getenv("MED_DRIVER")
    MED_ODBC_DRIVER = os.getenv("MED_ODBC_DRIVER")

    if not all([DB_HOST, DB_USER, DB_PASSWORD, DB_DATABASE, DB_DRIVER,MED_ODBC_DRIVER]):
        raise EnvironmentError("Database environment variables are not set correctly")
    
    return DB_HOST, DB_USER, DB_PASSWORD, DB_DATABASE, DB_DRIVER,MED_ODBC_DRIVER
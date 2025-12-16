import os

# Настройки среды
if os.name == 'nt':
    os.environ['HADOOP_HOME'] = 'C:\\hadoop'

POSTGRES_JAR = "org.postgresql:postgresql:42.7.8"

# Настройки БД
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "secret")


DB_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"

DB_PROPERTIES = {
    "user": DB_USER,
    "password": DB_PASS,
    "driver": "org.postgresql.Driver",
}

#  Список таблиц
TABLES_TO_LOAD = [
    "actor", "address", "category", "city", "country",
    "customer", "film", "film_actor", "film_category",
    "inventory", "language", "payment", "rental",
    "staff", "store"
]

def setup_environment():
    pass
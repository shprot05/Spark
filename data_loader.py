from config import DB_URL, DB_PROPERTIES, TABLES_TO_LOAD


def load_data(spark):
    data_frames = {}

    try:
        print("Попытка подключения к базе данных...")
        # Пробное чтение для проверки соединения (читаем первую таблицу из списка)
        spark.read.jdbc(url=DB_URL, table=TABLES_TO_LOAD[0], properties=DB_PROPERTIES).limit(1).collect()
        print("\nУСПЕШНО! Соединение установлено.")

    except Exception as e:
        print(f"\n--- ОШИБКА ПОДКЛЮЧЕНИЯ ---")
        print(f"Детали ошибки: {e}")
        raise e

    # Массовая загрузка
    for table in TABLES_TO_LOAD:
        df = spark.read.jdbc(url=DB_URL, table=table, properties=DB_PROPERTIES)
        data_frames[table] = df

    return data_frames
from pyspark.sql import functions as F


def run_category_film_count(dfs):
    """Запрос 1: Количество фильмов в каждой категории"""
    print("\n--- Запрос 1: Фильмы по категориям ---")
    category_df = dfs['category']
    film_category_df = dfs['film_category']

    result = category_df.join(film_category_df, "category_id") \
        .groupby("name") \
        .agg(F.count("film_id").alias("film_count")) \
        .orderBy(F.col("film_count").desc())

    result.show()


def run_actor_film_count(dfs):
    """Запрос 2: Топ актеров по количеству фильмов"""
    print("\n--- Запрос 2: Актеры по количеству фильмов ---")
    actor_df = dfs['actor']
    film_actor_df = dfs['film_actor']

    result = film_actor_df.join(actor_df, "actor_id") \
        .groupby("first_name") \
        .agg(F.count("film_id").alias("film_count")) \
        .orderBy(F.col("film_count").desc())

    result.show(10)


def run_revenue_by_category(dfs):
    """Запрос 3: Выручка по категориям"""
    print("\n--- Запрос 3: Выручка по категориям ---")
    result = dfs['category'] \
        .join(dfs['film_category'], "category_id") \
        .join(dfs['inventory'], "film_id") \
        .join(dfs['rental'], "inventory_id") \
        .join(dfs['payment'], "rental_id") \
        .groupBy("name") \
        .agg(F.sum("amount").alias("amount_sum")) \
        .orderBy(F.col("amount_sum").desc())

    result.show(3)


def run_missing_inventory(dfs):
    """Запрос 4: Фильмы, отсутствующие в инвентаре"""
    print("\n--- Запрос 4: Фильмы без инвентаря ---")
    result = dfs['film'].join(dfs['inventory'], "film_id", 'left') \
        .filter(F.col("inventory_id").isNull()) \
        .select("film_id") \
        .orderBy('film_id')

    result.show()


def run_top_actors_in_children(dfs):
    """Запрос 5: Топ актеров в категории Children"""
    print("\n--- Запрос 5: Актеры в категории Children ---")
    joined_df = dfs['actor'] \
        .join(dfs['film_actor'], "actor_id") \
        .join(dfs['film'], "film_id") \
        .join(dfs['film_category'], "film_id") \
        .join(dfs['category'], "category_id")

    result = joined_df \
        .filter(F.col("name") == "Children") \
        .groupBy("actor_id", "first_name", "last_name") \
        .agg(F.count("film_id").alias("film_count")) \
        .orderBy(F.col("film_count").desc())

    result.show(3)


def run_active_customers_by_city(dfs):
    """Запрос 6: Активные/Неактивные клиенты по городам"""
    print("\n--- Запрос 6: Клиенты по городам ---")
    joined_df = dfs['customer'] \
        .join(dfs['address'], "address_id") \
        .join(dfs['city'], "city_id")

    result = joined_df \
        .groupby("city_id", "city") \
        .agg(
        F.sum(F.when(F.col("active") == 1, 1).otherwise(0)).alias("active_customers"),
        F.sum(F.when(F.col("active") == 0, 1).otherwise(0)).alias("inactive_customers")) \
        .orderBy(F.col("inactive_customers").desc())

    result.show()


def run_complex_city_analysis(dfs):
    """Запрос 7: Анализ городов (начинаются на 'a' и содержат '-')"""
    print("\n--- Запрос 7: Сложный анализ городов ---")
    base_df = dfs['category'] \
        .join(dfs['film_category'], "category_id") \
        .join(dfs['film'], "film_id") \
        .join(dfs['inventory'], "film_id") \
        .join(dfs['rental'], "inventory_id") \
        .join(dfs['customer'], "customer_id") \
        .join(dfs['address'], "address_id") \
        .join(dfs['city'], "city_id")

    # Города на 'a'
    df_starts_with_a = base_df \
        .filter(F.col("city").like("a%")) \
        .groupBy("name") \
        .agg(F.count("rental_id").alias("rentals_count")) \
        .orderBy(F.col("rentals_count").desc()) \
        .limit(1) \
        .withColumn("group_name", F.lit("Города на а")) \
        .select("group_name", "name", "rentals_count")

    # Города с дефисом
    df_with_hyphen = base_df \
        .filter(F.col("city").like("%-%")) \
        .groupBy("name") \
        .agg(F.count("rental_id").alias("rentals_count")) \
        .orderBy(F.col("rentals_count").desc()) \
        .limit(1) \
        .withColumn("group_name", F.lit("Города с -")) \
        .select("group_name", "name", "rentals_count")

    result_union = df_starts_with_a.union(df_with_hyphen)
    result_union.show()
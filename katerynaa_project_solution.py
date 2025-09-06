"""
Airflow DAG для послідовного запуску ETL пайплайну
Landing -> Bronze -> Silver -> Gold
"""
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, trim, lower, regexp_replace, 
                                   when, isnan, isnull, avg, current_timestamp, lit)


def run_landing_to_bronze():
    """Landing to Bronze ETL Script.
    Завантажує CSV файли та зберігає як parquet у bronze шарі"""

    try:
        # Створення Spark сесії
        spark = SparkSession.builder \
            .appName("LandingToBronze") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()

        # Шляхи до файлів
        # athlete_bio_path = "athlete_bio.csv"
        # athlete_event_results_path = "athlete_event_results.csv"

        athlete_bio_path = "https://ftp.goit.study/neoversity/athlete_bio.csv"
        athlete_event_results_path = "https://ftp.goit.study/neoversity/athlete_event_results.csv"

        # Створення папок bronze
        os.makedirs("bronze/athlete_bio", exist_ok=True)
        os.makedirs("bronze/athlete_event_results", exist_ok=True)

        print("Початок обробки файлів...")

        # Обробка athlete_bio.csv
        print("Обробка athlete_bio.csv...")
        df_bio = spark.read.format("csv") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("encoding", "UTF-8") \
            .load(athlete_bio_path)

        print(f"Завантажено {df_bio.count()} рядків з athlete_bio")

        # Збереження як parquet
        df_bio.write.mode("overwrite") \
            .option("compression", "snappy") \
            .parquet("bronze/athlete_bio")

        print("athlete_bio збережено в bronze/athlete_bio")

        # Обробка athlete_event_results.csv
        print("Обробка athlete_event_results.csv...")
        df_results = spark.read.format("csv") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("encoding", "UTF-8") \
            .load(athlete_event_results_path)

        print(f"Завантажено {df_results.count()} рядків з athlete_event_results")

        # Збереження як parquet
        df_results.write.mode("overwrite") \
            .option("compression", "snappy") \
            .parquet("bronze/athlete_event_results")

        print("athlete_event_results збережено в bronze/athlete_event_results")

        # Закриття Spark сесії
        spark.stop()
        print("Landing to Bronze completed successfully.")
    except Exception as e:
        raise Exception(f"Landing to Bronze failed: {str(e)}")


def run_bronze_to_silver():
    """Run bronze_to_silver process"""
    try:
        # Створення Spark сесії
        spark = SparkSession.builder \
            .appName("BronzeToSilver") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()

        # Створення папок silver
        os.makedirs("silver/athlete_bio", exist_ok=True)
        os.makedirs("silver/athlete_event_results", exist_ok=True)

        print("Початок обробки bronze даних...")

        # Обробка athlete_bio
        print("Обробка athlete_bio...")
        df_bio = spark.read.parquet("bronze/athlete_bio")

        print(f"Завантажено {df_bio.count()} рядків з bronze/athlete_bio")

        # Отримуємо текстові колонки
        string_columns = [field.name for field in df_bio.schema.fields if field.dataType.typeName() == 'string']
        print(f"Текстові колонки: {string_columns}")

        # Очистка текстових колонок
        for col_name in string_columns:
            df_bio = df_bio.withColumn(col_name, 
                                    when(col(col_name).isNull() | (col(col_name) == ""), None)
                                    .otherwise(
                                        regexp_replace(
                                            trim(col(col_name)), 
                                            r'\s+', ' '  # заміна множинних пробілів на одинарні
                                        )
                                    ))

        # Видалення дублікатів
        df_bio_clean = df_bio.dropDuplicates()

        print(f"Після очистки та дедублікації: {df_bio_clean.count()} рядків")

        # Збереження у silver
        df_bio_clean.write.mode("overwrite") \
            .option("compression", "snappy") \
            .parquet("silver/athlete_bio")

        print("athlete_bio збережено в silver/athlete_bio")

        # Обробка athlete_event_results
        print("Обробка athlete_event_results...")
        df_results = spark.read.parquet("bronze/athlete_event_results")

        print(f"Завантажено {df_results.count()} рядків з bronze/athlete_event_results")

        # Отримуємо текстові колонки
        string_columns = [field.name for field in df_results.schema.fields if field.dataType.typeName() == 'string']
        print(f"Текстові колонки: {string_columns}")

        # Очистка текстових колонок
        for col_name in string_columns:
            df_results = df_results.withColumn(col_name, 
                                            when(col(col_name).isNull() | (col(col_name) == ""), None)
                                            .otherwise(
                                                regexp_replace(
                                                    trim(col(col_name)), 
                                                    r'\s+', ' '  # заміна множинних пробілів на одинарні
                                                )
                                            ))

        # Видалення дублікатів
        df_results_clean = df_results.dropDuplicates()

        print(f"Після очистки та дедублікації: {df_results_clean.count()} рядків")

        # Збереження у silver
        df_results_clean.write.mode("overwrite") \
            .option("compression", "snappy") \
            .parquet("silver/athlete_event_results")

        print("athlete_event_results збережено в silver/athlete_event_results")

        # Закриття Spark сесії
        spark.stop()
        print("Bronze to Silver completed successfully")
    except Exception as e:
        raise Exception(f"Bronze to Silver failed: {str(e)}")


def run_silver_to_gold():
    """Run silver_to_gold process"""
    try:
        # Створення Spark сесії
        spark = SparkSession.builder \
            .appName("SilverToGold") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()

        # Створення папки gold
        os.makedirs("gold/avg_stats", exist_ok=True)

        # Читання таблиць з silver шару
        print("Завантаження silver/athlete_bio...")
        df_bio = spark.read.parquet("silver/athlete_bio")
        print(f"Завантажено {df_bio.count()} рядків з athlete_bio")

        print("Завантаження silver/athlete_event_results...")
        df_results = spark.read.parquet("silver/athlete_event_results")
        print(f"Завантажено {df_results.count()} рядків з athlete_event_results")

        # Показуємо схему для перевірки колонок
        print("Схема athlete_bio:")
        df_bio.printSchema()

        print("Схема athlete_event_results:")
        df_results.printSchema()

        # Join таблиць за athlete_id
        print("Виконання join за athlete_id...")
        df_joined = df_bio.join(df_results, on="athlete_id", how="inner")\
                        .drop(df_results.country_noc)   # видалення колонки country_noc з таблиці results, 
                                                        # залишаємо з табоиці bio для уникнення дублікатів 
                                                        # та конфліктів

        print(f"Після join: {df_joined.count()} рядків")

        # Групування та обчислення середніх значень
        print("Обчислення середніх значень weight та height за sport, medal, sex, country_noc...")
        df_aggregated = df_joined.groupBy("sport", "medal", "sex", "country_noc") \
            .agg(
                avg("weight").alias("avg_weight"),
                avg("height").alias("avg_height")
            )

        print(f"Отримано {df_aggregated.count()} груп з агрегованими даними")

        # Додавання timestamp
        print("Додавання timestamp...")
        df_final = df_aggregated.withColumn("timestamp", current_timestamp())

        # Показуємо перші кілька рядків результату
        print("Перші 10 рядків результату:")
        df_final.show(10, truncate=False)

        # Збереження у gold шар
        print("Збереження в gold/avg_stats...")
        df_final.write.mode("overwrite") \
            .option("compression", "snappy") \
            .parquet("gold/avg_stats")

        print("Дані збережено в gold/avg_stats")

        # Закриття Spark сесії
        spark.stop()
        print("Silver to Gold completed successfully")
    except Exception as e:
        raise Exception(f"Silver to Gold failed: {str(e)}")
    

# Параметри DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 9, 6, 0, 0),
}

# Створення DAG
with DAG(
    'athlete_data_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for athlete data processing',
    schedule=None,
    catchup=False,
    tags=['katerynaa'],
) as dag:


    # Tasks with PythonOperator
    landing_to_bronze_task = PythonOperator(
        task_id='landing_to_bronze',
        python_callable=run_landing_to_bronze,
        dag=dag,
    )

    bronze_to_silver_task = PythonOperator(
        task_id='bronze_to_silver',
        python_callable=run_bronze_to_silver,
        dag=dag,
    )

    silver_to_gold_task = PythonOperator(
        task_id='silver_to_gold',
        python_callable=run_silver_to_gold,
        dag=dag,
    )

    # Set task dependencies
    landing_to_bronze_task >> bronze_to_silver_task >> silver_to_gold_task
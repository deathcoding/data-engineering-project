# from pyspark.sql import SparkSession
# from pyspark.sql.types import (
#     StructType,
#     StructField,
#     StringType,
# )
# from pyspark.sql.functions import from_json, col
# from src.constants import POSTGRES_URL, POSTGRES_PROPERTIES, DB_FIELDS
# import logging

# logging.basicConfig(
#     level=logging.INFO, format="%(asctime)s:%(funcName)s:%(levelname)s:%(message)s"
# )

# def create_spark_session() -> SparkSession:
#     spark = (
#         SparkSession.builder.appName("PostgreSQL Connection with PySpark")
#         .config(
#             "spark.jars.packages",
#             "org.postgresql:postgresql:42.5.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",

#         )
#         .getOrCreate()
#     )

#     logging.info("Spark session created successfully")
#     return spark


# def create_initial_dataframe(spark_session):
#     """
#     Reads the streaming data and creates the initial dataframe accordingly.
#     """
#     try:
#         # Gets the streaming data from topic random_names
#         df = (
#             spark_session.readStream.format("kafka")
#             .option("kafka.bootstrap.servers", "kafka:9092")
#             .option("subscribe", "rappel_conso")
#             .option("startingOffsets", "earliest")
#             .load()
#         )
#         logging.info("Initial dataframe created successfully")
#     except Exception as e:
#         logging.warning(f"Initial dataframe couldn't be created due to exception: {e}")
#         raise

#     return df


# def create_final_dataframe(df):
#     """
#     Modifies the initial dataframe, and creates the final dataframe.
#     """
#     schema = StructType(
#         [StructField(field_name, StringType(), True) for field_name in DB_FIELDS]
#     )
#     df_out = (
#         df.selectExpr("CAST(value AS STRING)")
#         .select(from_json(col("value"), schema).alias("data"))
#         .select("data.*")
#     )
#     return df_out


# def start_streaming(df_parsed, spark):
#     """
#     Starts the streaming to table spark_streaming.rappel_conso in postgres
#     """
#     # Read existing data from PostgreSQL
#     existing_data_df = spark.read.jdbc(
#         POSTGRES_URL, "rappel_conso_table", properties=POSTGRES_PROPERTIES
#     )

#     unique_column = "reference_fiche"

#     logging.info("Start streaming ...")
#     query = df_parsed.writeStream.foreachBatch(
#         lambda batch_df, _: (
#            batch_df.write
#             .mode("overwrite")
#             .jdbc(POSTGRES_URL, "rappel_conso_table", properties=POSTGRES_PROPERTIES)
#         )
#     ).trigger(once=True) \
#         .start()

#     return query.awaitTermination()


# def write_to_postgres():
#     spark = create_spark_session()
#     df = create_initial_dataframe(spark)
#     df_final = create_final_dataframe(df)
#     start_streaming(df_final, spark=spark)


# if __name__ == "__main__":
#     write_to_postgres()


import os  # <--- Нужно для чтения переменных окружения
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)
from pyspark.sql.functions import from_json, col
from src.constants import POSTGRES_URL, POSTGRES_PROPERTIES, DB_FIELDS
import logging

from dotenv import load_dotenv
load_dotenv()

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s:%(funcName)s:%(levelname)s:%(message)s"
)

def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("PostgreSQL Connection with PySpark")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.5.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .getOrCreate()
    )
    logging.info("Spark session created successfully")
    return spark

def create_initial_dataframe(spark_session):
    try:
        df = (
            spark_session.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "rappel_conso")
            .option("startingOffsets", "earliest")
            .load()
        )
        logging.info("Initial dataframe created successfully")
    except Exception as e:
        logging.warning(f"Initial dataframe couldn't be created due to exception: {e}")
        raise
    return df

def create_final_dataframe(df):
    schema = StructType(
        [StructField(field_name, StringType(), True) for field_name in DB_FIELDS]
    )
    df_out = (
        df.selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), schema).alias("data"))
        .select("data.*")
    )
    return df_out

def start_streaming(df_parsed, spark):
    """
    Starts the streaming to table spark_streaming.rappel_conso in postgres
    """
    logging.info("Start streaming ...")
    
    # --- ИСПРАВЛЕНИЕ 1: Получаем пароль из переменной окружения ---
    # Убедитесь, что в DAG передается ENV 'POSTGRES_PASSWORD'
    pg_password = os.getenv('POSTGRES_PASSWORD')
    
    # Обновляем свойства подключения (копируем, чтобы не менять глобальный объект)
    props = POSTGRES_PROPERTIES.copy()
    if pg_password:
        props["password"] = pg_password
    else:
        logging.warning("POSTGRES_PASSWORD not found in env vars!")

    # --- ИСПРАВЛЕНИЕ 2: Удалено бессмысленное чтение spark.read.jdbc ---
    # Оно вызывало ошибку и не использовалось в логике.
    
    # Логика записи
    query = df_parsed.writeStream.foreachBatch(
        lambda batch_df, _: (
           batch_df.write
            # ВАЖНО: 'overwrite' очищает таблицу при каждом батче! 
            # Если вы хотите копить данные, используйте 'append'.
            # Но для append нужно решить проблему дубликатов (primary key).
            .mode("overwrite") 
            .jdbc(POSTGRES_URL, "rappel_conso_table", properties=props)
        )
    ).trigger(once=True) \
        .start()

    return query.awaitTermination()

def write_to_postgres():
    spark = create_spark_session()
    df = create_initial_dataframe(spark)
    df_final = create_final_dataframe(df)
    start_streaming(df_final, spark=spark)

if __name__ == "__main__":
    write_to_postgres()

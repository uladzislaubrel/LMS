import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def calculate_metrics(input_path, output_path):
    # Инициализируем Spark
    spark = SparkSession.builder \
        .appName("HelsinkiMetricsCalculator") \
        .getOrCreate()

    print(f"Reading data from: {input_path}")
    
    # Load raw data
    df = spark.read.csv(input_path, header=True, inferSchema=True)

    # 3.1. Группировка по станции отправления (Departure Aggregation)
    departure_metrics = df.groupBy("departure_name") \
        .count() \
        .withColumnRenamed("count", "departure_count")

    # 3.2. Группировка по станции возврата (Return Aggregation)
    return_metrics = df.groupBy("return_name") \
        .count() \
        .withColumnRenamed("count", "return_count")

    # Соединяем метрики в одну таблицу (Join)
    final_metrics = departure_metrics.join(return_metrics, 
                                          departure_metrics.departure_name == return_metrics.return_name, 
                                          "full") \
                                     .drop("return_name")

    # Save to S3 (или пока локально для теста)
    print(f"Saving metrics to: {output_path}")
    final_metrics.write.mode("overwrite").csv(output_path, header=True)

    spark.stop()

if __name__ == "__main__":
    # Аргументы будут передаваться из Airflow
    if len(sys.argv) > 2:
        calculate_metrics(sys.argv[1], sys.argv[2])
    else:
        print("Usage: python metrics_calculator.py <input_path> <output_path>")
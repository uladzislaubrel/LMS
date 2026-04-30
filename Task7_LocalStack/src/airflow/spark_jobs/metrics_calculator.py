import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def calculate_metrics(input_path, output_path):
    spark = SparkSession.builder.appName("HelsinkiMetrics").getOrCreate()
    print(f"Reading data from: {input_path}")
    df = spark.read.csv(input_path, header=True, inferSchema=True)

    # 1. Базовые расчеты (скорость и извлечение даты из таймстемпа)
    df = df.withColumn("speed_kmh", 
        F.when(F.col("`duration (sec.)`") > 0, 
               (F.col("`distance (m)`") / 1000) / (F.col("`duration (sec.)`") / 3600)
        ).otherwise(0)
    )
    # Отрезаем первые 10 символов от "2016-05-02T09:31:00..." -> "2016-05-02"
    df = df.withColumn("date_val", F.substring(F.col("departure"), 1, 10))

    # =========================================================================
    # 2. СУЩНОСТЬ 1: СТАНЦИИ (Считаем только отправления и возвраты)
    # =========================================================================
    dep_df = df.groupBy(F.col("departure_name").alias("station_name")).agg(F.count("*").alias("departure_count"))
    ret_df = df.groupBy(F.col("return_name").alias("station_name")).agg(F.count("*").alias("return_count"))
    
    station_metrics = dep_df.join(ret_df, "station_name", "full").select(
        F.lit("STATION").alias("metric_level"),
        F.lit(None).cast("string").alias("date_val"),
        "station_name",
        "departure_count",
        "return_count",
        F.lit(None).cast("double").alias("avg_distance"),
        F.lit(None).cast("double").alias("avg_duration"),
        F.lit(None).cast("double").alias("avg_speed"),
        F.lit(None).cast("double").alias("avg_temp")
    )

    # =========================================================================
    # 3. СУЩНОСТЬ 2: ДНИ (Считаем средние показатели за каждый день)
    # =========================================================================
    daily_metrics = df.groupBy("date_val").agg(
        F.round(F.avg("`distance (m)`"), 2).alias("avg_distance"),
        F.round(F.avg("`duration (sec.)`"), 2).alias("avg_duration"),
        F.round(F.avg("speed_kmh"), 4).alias("avg_speed"),
        F.round(F.avg("`Air temperature (degC)`"), 1).alias("avg_temp")
    ).select(
        F.lit("DAILY").alias("metric_level"),
        "date_val",
        F.lit("ALL").alias("station_name"),
        F.lit(None).cast("long").alias("departure_count"),
        F.lit(None).cast("long").alias("return_count"),
        "avg_distance", "avg_duration", "avg_speed", "avg_temp"
    )

    # =========================================================================
    # 4. СУЩНОСТЬ 3: МЕСЯЦ (Средние показатели за весь файл)
    # =========================================================================
    monthly_metrics = df.agg(
        F.round(F.avg("`distance (m)`"), 2).alias("avg_distance"),
        F.round(F.avg("`duration (sec.)`"), 2).alias("avg_duration"),
        F.round(F.avg("speed_kmh"), 4).alias("avg_speed"),
        F.round(F.avg("`Air temperature (degC)`"), 1).alias("avg_temp")
    ).select(
        F.lit("MONTHLY").alias("metric_level"),
        F.lit(None).cast("string").alias("date_val"),
        F.lit("ALL").alias("station_name"),
        F.lit(None).cast("long").alias("departure_count"),
        F.lit(None).cast("long").alias("return_count"),
        "avg_distance", "avg_duration", "avg_speed", "avg_temp"
    )

    # 5. СКЛЕИВАЕМ ВСЕ ТРИ ТАБЛИЦЫ В ОДНУ И СОХРАНЯЕМ
    final_df = station_metrics.unionByName(daily_metrics).unionByName(monthly_metrics)
    
    print(f"Saving metrics to: {output_path}")
    final_df.write.mode("overwrite").csv(output_path, header=True)
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) > 2:
        calculate_metrics(sys.argv[1], sys.argv[2])
    else:
        print("Usage: metrics_calculator.py <input> <output>")
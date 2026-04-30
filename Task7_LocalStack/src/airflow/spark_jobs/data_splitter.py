import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


load_dotenv()

def split_data():
    # Spark initialization
    spark = SparkSession.builder \
        .appName("HelsinkiDataSplitter") \
        .getOrCreate()
    
    raw_path = os.getenv("RAW_DATA_PATH")
    output_path = os.getenv("OUTPUT_DATA_PATH")

    print(f"Reading file from: {raw_path}")
    # Read CSV
    df = spark.read.csv(raw_path, header=True, inferSchema=True)

    # Add colimns for partition
    df = df.withColumn("departure_ts", F.to_timestamp("departure")) \
           .withColumn("year", F.year("departure_ts")) \
           .withColumn("month", F.month("departure_ts"))

    # Write in folders
    print("Partitioning data... this might take a minute.")
    df.write.partitionBy("year", "month").mode("overwrite").csv(output_path, header=True)
    
    print(f"Done! Check your folder: {output_path}")
    spark.stop()

if __name__ == "__main__":
    split_data()
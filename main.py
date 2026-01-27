import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

def init_spark() -> SparkSession:
    return SparkSession.builder \
        .appName("ENBD_Personal_Refresher")
        .master("local[*]") \
        .getOrCreate()

print("LOG: Starting the Spark Pipeline...")

def run_pipeline():
    spark = init_spark()
    
    #1 mock data
    
    data = [
        ("CUST001", "2024-01-01", 500.0, "Retail"),
        ("CUST001", "2024-01-02", 1500.0, "Jewelry"),
        ("CUST002", "2024-01-01", 50.0, "Grocery"),
        ("CUST001", "2024-01-03", 200.0, "Retail")
    ]
    
    columns = ["cust_id", "txn_date","amount","category"]
    df = spark.createDataFrame(data,columns)
    
    
    #logic: if current_transaction > 2x the customer's average, flag it
    w = Window.partitionBy("cust_id")
    df = df.withColumn("avg_spend", F.avg("amount").over(w))
    df = df.withColumn("is_anomaly", F.when(F.col("amount") > 2 * F.col("avg_spend"), True).otherwise(False))
    
    
    #output
    print("Processed Financial data:")
    df.show()
    
    #save as parquet
    df.write.mode("overwrite").parquet("data/processed_txns.parquet")
    
    
if __name__ == "__main__":
    run_pipeline()
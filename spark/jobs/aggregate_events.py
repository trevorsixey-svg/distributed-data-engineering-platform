"""Optional PySpark aggregation over Silver Parquet events."""
from __future__ import annotations
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",default="data/silver/events")
    parser.add_argument("--output",default="data/gold/spark_aggregates")
    args=parser.parse_args()
    spark=SparkSession.builder.appName("distributed-event-aggregates").getOrCreate()
    try:
        events=spark.read.parquet(args.input)
        result=(events.groupBy("category").agg(F.count("*").alias("events"),
            F.countDistinct("customer_token").alias("customers"),
            F.sum("gross_value").alias("gross_value"),
            F.sum("refund_value").alias("refund_value")))
        result.write.mode("overwrite").parquet(args.output)
        result.show(truncate=False)
    finally:
        spark.stop()

if __name__=="__main__": main()

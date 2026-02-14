import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, to_date
from pyspark.sql.types import StructType, StructField, StringType
from _utils import list_date_dirs, ensure_dir

def main(raw: str, silver: str):
    spark = SparkSession.builder.appName("customers_to_silver").getOrCreate()

    dates = list_date_dirs(raw)
    if not dates:
        raise RuntimeError(f"No date folders found in {raw}")

    latest = dates[-1]
    print(f"Latest customers dump folder: {latest}")

    schema = StructType([
        StructField("Id", StringType(), True),
        StructField("FirstName", StringType(), True),
        StructField("LastName", StringType(), True),
        StructField("Email", StringType(), True),
        StructField("RegistrationDate", StringType(), True),
        StructField("State", StringType(), True),
    ])

    df = spark.read.option("header", True).schema(schema).csv(f"{raw}/{latest}/*.csv")

    silver_df = (
        df
        .withColumn("client_id", trim(col("Id")))
        .withColumn("first_name", trim(col("FirstName")))
        .withColumn("last_name", trim(col("LastName")))
        .withColumn("email", lower(trim(col("Email"))))
        .withColumn("registration_date", to_date(trim(col("RegistrationDate")), "yyyy-M-d"))
        .withColumn("state", trim(col("State")))
        .select("client_id", "first_name", "last_name", "email", "registration_date", "state")
    )

    ensure_dir(silver)
    silver_df.write.mode("overwrite").parquet(silver)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--silver", required=True)
    args = p.parse_args()
    main(args.raw, args.silver)

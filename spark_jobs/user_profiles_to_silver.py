import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, split, to_date
from _utils import ensure_dir

def main(raw_file: str, silver: str):
    spark = SparkSession.builder.appName("user_profiles_to_silver").getOrCreate()

    df = spark.read.option("mode", "PERMISSIVE").json(raw_file)

    name_parts = split(trim(col("full_name")), " ")

    out = (
        df
        .withColumn("email", lower(trim(col("email"))))
        .withColumn("first_name", name_parts.getItem(0))
        .withColumn("last_name", name_parts.getItem(1))
        .withColumn("birth_date", to_date(trim(col("birth_date")), "yyyy-MM-dd"))
        .withColumn("state", trim(col("state")))
        .withColumn("phone_number", trim(col("phone_number")))
        .select("email", "first_name", "last_name", "state", "birth_date", "phone_number")
    )

    ensure_dir(silver)
    out.write.mode("overwrite").parquet(silver)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw_file", required=True)
    p.add_argument("--silver", required=True)
    args = p.parse_args()
    main(args.raw_file, args.silver)

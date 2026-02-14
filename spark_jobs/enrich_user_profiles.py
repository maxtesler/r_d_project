import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, lower, trim
from _utils import ensure_dir

def main(customers_silver: str, profiles_silver: str, gold: str):
    gold = os.path.abspath(gold)
    spark = SparkSession.builder.appName("enrich_user_profiles").getOrCreate()

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    c_raw = spark.read.parquet(customers_silver)
    p_raw = spark.read.parquet(profiles_silver)

    # customers -> префікс c_
    c = (
        c_raw
        .withColumn("email_norm", lower(trim(col("email"))))
        .withColumnRenamed("email", "c_email")
        .withColumnRenamed("first_name", "c_first_name")
        .withColumnRenamed("last_name", "c_last_name")
        .withColumnRenamed("state", "c_state")
    )

    # profiles -> префікс p_
    p = (
        p_raw
        .withColumn("email_norm", lower(trim(col("email"))))
        .withColumnRenamed("email", "p_email")
        .withColumnRenamed("first_name", "p_first_name")
        .withColumnRenamed("last_name", "p_last_name")
        .withColumnRenamed("state", "p_state")
        .withColumnRenamed("birth_date", "p_birth_date")
        .withColumnRenamed("phone_number", "p_phone_number")
    )

    joined = c.join(p, on="email_norm", how="left")

    enriched = (
        joined
        # беремо те, що заповнене в customers, і доповнюємо з profiles
        .withColumn("first_name", coalesce(col("c_first_name"), col("p_first_name")))
        .withColumn("last_name",  coalesce(col("c_last_name"),  col("p_last_name")))
        .withColumn("state",      coalesce(col("c_state"),      col("p_state")))
        .withColumn("email",      coalesce(col("c_email"),      col("p_email")))
    )

    final_df = enriched.select(
        col("client_id"),
        col("first_name"),
        col("last_name"),
        col("email"),
        col("registration_date"),
        col("state"),
        col("p_birth_date").alias("birth_date"),
        col("p_phone_number").alias("phone_number"),
    )

    final_df.write.mode("overwrite").parquet(gold)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--customers_silver", required=True)
    p.add_argument("--profiles_silver", required=True)
    p.add_argument("--gold", required=True)
    args = p.parse_args()
    main(args.customers_silver, args.profiles_silver, args.gold)

# ============================================
# Task 8: Performance experiment
# Author: Benouarab Melissa (ID: 222233149817)
# ============================================

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================
# Task 8: Run Task 3
# Author: Benouarab Melissa (ID: 222233149817)
# ============================================

def run_task3(data_path, file_format):

    # Read ratings
    if file_format == "csv":
        df = spark.read.csv(
            data_path,
            header=True,
            inferSchema=True
        )
    else:
        df = spark.read.parquet(data_path)

    # Total ratings
    total_ratings = df.count()

    # Step 1: Ratings per star
    ratings_per_star = df.groupBy("rating").agg(
        F.count("*").alias("count")
    )

    ratings_per_star.select(
        "rating",
        "count",
        (F.col("count") / total_ratings * 100).alias("share")
    ).orderBy("rating").collect()

    # Step 2: Ratings per user
    per_user = df.groupBy("user_id").agg(
        F.count("*").alias("ratings")
    )

    per_user.agg(
        F.min("ratings").alias("smallest"),
        F.percentile_approx("ratings", 0.5).alias("median"),
        F.max("ratings").alias("largest")
    ).collect()

    # Step 3: Ratings per book
    per_book = df.groupBy("book_id").agg(
        F.count("*").alias("ratings"),
        F.avg("rating").alias("avg_rating")
    )

    per_book.collect()


# ============================================
# Task 8: Benchmark execution
# Author: Benouarab Melissa (ID: 222233149817)
# ============================================

def benchmark(master, data_path, file_format):

    global spark

    # Start Spark with requested configuration
    spark = (
        SparkSession.builder
        .master(master)
        .appName("Task8_Benchmark")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    times = []

    for run in range(3):

        start = time.perf_counter()

        run_task3(data_path, file_format)

        elapsed = time.perf_counter() - start

        times.append(elapsed)

        print(f"Run {run + 1}: {elapsed:.2f} seconds")

    average = sum(times) / len(times)

    print(f"Average: {average:.2f} seconds")

    spark.stop()

    return times, average


# ============================================
# Task 8: Main benchmark
# Author: Benouarab Melissa (ID: 222233149817)
# ============================================

if __name__ == "__main__":

    results = {}

    # Test 1: local[1] + CSV
    print("\nTest 1: local[1] + CSV")
    results["local[1] + CSV"] = benchmark(
        "local[1]",
        "data/ratings.csv",
        "csv"
    )

    # Test 2: local[*] + CSV
    print("\nTest 2: local[*] + CSV")
    results["local[*] + CSV"] = benchmark(
        "local[*]",
        "data/ratings.csv",
        "csv"
    )

    # Test 3: local[*] + Parquet
    print("\nTest 3: local[*] + Parquet")
    results["local[*] + Parquet"] = benchmark(
        "local[*]",
        "data/ratings_parquet",
        "parquet"
    )

    print("\n========== FINAL RESULTS ==========")

    for name, result in results.items():
        print(f"{name}: {result[1]:.2f} seconds")
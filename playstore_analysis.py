# ============================================================
# Google Play Store Analysis — PySpark
# Author: Aaditya Patel
# Tools: PySpark, Spark SQL, Pandas, Matplotlib, Seaborn
# Dataset: https://www.kaggle.com/datasets/lava18/google-play-store-apps
# ============================================================

# Install PySpark if running locally:
# pip install pyspark

import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, col, sum as spark_sum

# ── 1. Initialize Spark Session ──────────────────────────────
spark = SparkSession.builder.appName("GooglePlayStoreAnalysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")  # suppress verbose logs

# ── 2. Load Data ─────────────────────────────────────────────
df = spark.read.csv(
    "googleplaystore.csv",
    header=True,
    inferSchema=True,
    sep=",",
    escape='"'
)

print(f"Total records loaded: {df.count()}")
df.show(3)

# ── 3. Drop unused columns ───────────────────────────────────
df = df.drop("Size", "Content Rating", "Last Updated", "Current Ver", "Android Ver")

# ── 4. Clean and cast columns ────────────────────────────────
df = (
    df
    .withColumn("Reviews", col("Reviews").cast("int"))
    .withColumn("Installs", regexp_replace("Installs", "[^0-9]", "").cast("long"))
    .withColumn("Price",    regexp_replace("Price", r"[$]", "").cast("float"))
)

# Drop rows with nulls in key columns after casting
df = df.dropna(subset=["App", "Category", "Rating", "Installs"])

print(f"Records after cleaning: {df.count()}")
df.printSchema()

# ── 5. Register as Spark SQL temp view ───────────────────────
df.createOrReplaceTempView("googleplaystore")

# ── 6. Analysis 1: Top 10 apps by review count ───────────────
print("\n--- Top 10 Apps by Review Count ---")
top_reviews = spark.sql("""
    SELECT App, SUM(Reviews) AS total_reviews
    FROM googleplaystore
    GROUP BY App
    ORDER BY total_reviews DESC
    LIMIT 10
""")
top_reviews.show()

# Plot
df_reviews = top_reviews.toPandas()
plt.figure(figsize=(12, 5))
plt.bar(df_reviews["App"], df_reviews["total_reviews"], color="#4C72B0")
plt.xticks(rotation=45, ha="right")
plt.xlabel("App")
plt.ylabel("Total Reviews")
plt.title("Top 10 Apps by Review Count")
plt.tight_layout()
plt.savefig("output/top10_reviews.png", dpi=150)
plt.show()

# ── 7. Analysis 2: Top 10 apps by installs ───────────────────
print("\n--- Top 10 Apps by Installs ---")
top_installs = spark.sql("""
    SELECT App, Type, SUM(Installs) AS total_installs
    FROM googleplaystore
    GROUP BY App, Type
    ORDER BY total_installs DESC
    LIMIT 10
""")
top_installs.show()

# Plot
df_installs = top_installs.toPandas()
plt.figure(figsize=(12, 5))
sns.barplot(data=df_installs, x="App", y="total_installs", hue="Type")
plt.xticks(rotation=45, ha="right")
plt.title("Top 10 Apps by Total Installs")
plt.ylabel("Total Installs")
plt.tight_layout()
plt.savefig("output/top10_installs.png", dpi=150)
plt.show()

# ── 8. Analysis 3: Top 10 paid apps by installs ──────────────
print("\n--- Top 10 Paid Apps by Installs ---")
top_paid = spark.sql("""
    SELECT App, SUM(Installs) AS total_installs
    FROM googleplaystore
    WHERE Type = 'Paid'
    GROUP BY App
    ORDER BY total_installs DESC
    LIMIT 10
""")
top_paid.show()

# ── 9. Analysis 4: Top paid apps with rating > 4.5 ───────────
print("\n--- Top Paid Apps with Rating > 4.5 ---")
top_paid_rated = spark.sql("""
    SELECT App, SUM(Installs) AS total_installs
    FROM googleplaystore
    WHERE Type = 'Paid' AND Rating > 4.5
    GROUP BY App
    ORDER BY total_installs DESC
    LIMIT 10
""")
top_paid_rated.show()

# Plot — pie chart
df_paid_rated = top_paid_rated.toPandas()
plt.figure(figsize=(8, 8))
plt.pie(
    df_paid_rated["total_installs"],
    labels=df_paid_rated["App"],
    autopct="%1.1f%%",
    startangle=140
)
plt.title("Top Paid Apps with Rating > 4.5 — Install Share")
plt.tight_layout()
plt.savefig("output/top_paid_high_rated.png", dpi=150)
plt.show()

# ── 10. Bonus: Category-level install summary ─────────────────
print("\n--- Installs by Category (Top 15) ---")
category_summary = spark.sql("""
    SELECT Category,
           COUNT(*) AS app_count,
           ROUND(AVG(Rating), 2) AS avg_rating,
           SUM(Installs) AS total_installs
    FROM googleplaystore
    GROUP BY Category
    ORDER BY total_installs DESC
    LIMIT 15
""")
category_summary.show()

spark.stop()
print("\nAnalysis complete. Charts saved to /output/")

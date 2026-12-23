from pathlib import Path
from pyspark.sql import SparkSession

LAKE = Path(__file__).resolve().parent / "lake"
LANDING = str(LAKE / "landing")
BRONZE = str(LAKE / "bronze")           # Raw data
SILVER = str(LAKE / "silver")           # Cleansed/refined data
GOLD = str(LAKE / "gold")               # Consumption-ready data
STAGING = str(LAKE / "_staging")        # Use underscore so that folder is hidden when Spark reads parent folder
QUARANTINE = str(LAKE / "quarantine")   # Bad data gets sent here

def get_spark():
    spark = (SparkSession.builder
            .appName("data-engineering-data-lake")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
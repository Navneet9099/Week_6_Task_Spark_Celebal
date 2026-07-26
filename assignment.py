from pyspark.sql import SparkSession
from pyspark.sql.functions import col
# Create Spark Session
spark = SparkSession.builder \
    .appName("Week6 Assignment") \
    .getOrCreate()
# Read CSV
df = spark.read.csv(
    "Data/Source.csv",
    header=True,
    inferSchema=True
)
# Filter rows where region is 'North' OR priority is 'High'
filtered_df = df.filter(
    (col("region") == "North") |
    (col("priority") == "High")
)
# Display the filtered records
filtered_df.show()
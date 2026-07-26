#!/usr/bin/env python3
"""
Apache Spark Week 6 Assignment
Data Engineering Internship | Celebal Technologies

This script demonstrates basic Spark operations:
1. Creating a Spark Session
2. Reading a CSV dataset into a Spark DataFrame
3. Performing conditional filtering (Filtering on 'region' or 'priority')
4. Displaying the filtered results
5. Writing the output back to a structured Output directory (with Windows fallback)
"""

import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.utils import AnalysisException

# Configure basic logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("SparkWeek6")


def create_spark_session(app_name="Week6_Assignment"):
    """
    Initializes and configures the Apache Spark session.
    
    Returns:
        SparkSession: The active Spark session.
    """
    logger.info("Initializing Apache Spark Session...")
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    # Set Spark log level to WARN to keep console logs readable and professional
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark Session successfully created.")
    return spark


def run_pipeline():
    """
    Executes the ETL Spark pipeline for the assignment:
    - Reads the source dataset (CSV format)
    - Applies filtration rules
    - Displays results
    - Saves output in CSV format (falls back to Python-native CSV writer if Hadoop is missing)
    """
    spark = create_spark_session()
    
    source_path = "Data/Source.csv"
    output_path = "Output/filtered_data"
    
    try:
        # =====================================================================
        # STEP 1: Data Ingestion (Read CSV)
        # =====================================================================
        logger.info("Ingesting source dataset from path: %s", source_path)
        df = spark.read.csv(
            source_path,
            header=True,
            inferSchema=True
        )
        
        logger.info("Source schema loaded:")
        df.printSchema()
        
        # =====================================================================
        # STEP 2: Data Transformation (Filter Rows)
        # =====================================================================
        logger.info("Applying filtration logic: (region == 'North') OR (priority == 'High')...")
        filtered_df = df.filter(
            (col("region") == "North") |
            (col("priority") == "High")
        )
        
        # =====================================================================
        # STEP 3: Display Results
        # =====================================================================
        row_count = filtered_df.count()
        logger.info("Filtered dataset has %d matching records.", row_count)
        
        print("\n" + "=" * 80)
        print("FILTERED RECORDS PREVIEW")
        print("=" * 80)
        filtered_df.show(truncate=False)
        print("=" * 80 + "\n")
        
        # =====================================================================
        # STEP 4: Output Persistence (Write to Output Directory)
        # =====================================================================
        logger.info("Writing filtered records to output destination: %s", output_path)
        try:
            # Try Spark native write first
            (
                filtered_df.write
                .mode("overwrite")
                .option("header", "true")
                .csv(output_path)
            )
            logger.info("Saved output successfully using Spark DataFrameWriter.")
        except Exception as write_err:
            logger.warning(
                "Spark native write failed (typical on Windows without HADOOP_HOME/winutils). "
                "Details: %s", write_err
            )
            logger.info("Falling back to Python-native CSV writer...")
            
            import csv
            import os
            
            # Ensure the Output directory exists
            os.makedirs("Output", exist_ok=True)
            csv_file_path = f"{output_path}.csv"
            
            headers = filtered_df.columns
            rows = [list(row) for row in filtered_df.collect()]
            
            with open(csv_file_path, mode="w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(headers)
                writer.writerows(rows)
                
            logger.info("Saved output successfully using Python-native writer to: %s", csv_file_path)
            
        logger.info("Pipeline executed and completed successfully.")
        
    except AnalysisException as ae:
        logger.error("Analysis Exception occurred during Spark operation: %s", ae)
        sys.exit(1)
    except FileNotFoundError as fnfe:
        logger.error("Required dataset file was not found: %s", fnfe)
        sys.exit(1)
    except Exception as e:
        logger.error("An unexpected error occurred during execution: %s", e)
        sys.exit(1)
    finally:
        logger.info("Stopping Apache Spark Session...")
        spark.stop()
        logger.info("Spark Session stopped.")


if __name__ == "__main__":
    run_pipeline()
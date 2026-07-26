# Apache Spark Data Processing Pipeline — Week 6 Assignment

![Apache Spark Project Banner](assets/banner.png)

[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-E25A1C.svg?style=for-the-badge&logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB.svg?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](LICENSE)
[![Internship Status](https://img.shields.io/badge/Internship-Celebal%20Technologies-blue.svg?style=for-the-badge)](https://celebaltech.com/)

An educational and production-ready Apache Spark project demonstrating data ingestion, filtering transformations, logging control, and file persistence. This project represents the **Week 6 Apache Spark Assignment** completed during the Data Engineering Internship at **Celebal Technologies**.

---

## 📌 Project Overview & Objectives

The goal of this assignment is to process transactional data to extract records meeting specific regional and priority constraints. The pipeline:
1.  Loads a structured CSV dataset of product sales transactions.
2.  Filters out records where the `region` is **North** OR the `priority` is **High**.
3.  Displays the results on the console in a structured table.
4.  Saves the output back to disk in `Output/` for downstream systems.

---

## 🏗️ Architecture & Core Concepts

Apache Spark uses a **master-slave** architecture to handle distributed data processing. Below is a conceptual overview of the processing flow.

### 1. Spark Architecture Overview

![Spark Core Architecture](docs/Spark_Architecture.png)

Spark distributes tasks across multiple nodes. The main components are:
*   **Driver Program:** The process that runs the `main()` function of the application, creates the `SparkSession`, translates user code into logical execution plans, and schedules tasks.
*   **Cluster Manager:** An external service (e.g., Standalone, YARN, Mesos, Kubernetes) that allocates resources across the cluster.
*   **Worker Nodes / Executors:** Agent processes running on worker machines that execute individual tasks assigned by the driver, store partition data in memory, and report status back to the driver.

### 2. Job Execution (DAG & Lazy Evaluation)

![Spark DAG Flow](docs/DAG.png)

*   **Directed Acyclic Graph (DAG):** When transformations are called, Spark builds a logical DAG of execution steps. This graph shows the sequence of operations (Stage 1 ➡️ Stage 2) without executing them immediately.
*   **Lazy Evaluation:** Spark does not compute transformations immediately. It waits until an **action** (like `show()`, `count()`, or `write`) is called. This allows the catalyst optimizer to analyze the entire graph and optimize execution.
*   **Predicate Pushdown:** During CSV/Parquet reading, Spark can push filtering logic (like `region == 'North'`) down to the data storage layer. This minimizes the amount of data read into memory, saving significant I/O.

---

## 📁 Folder Structure

| Path | Type | Description |
| :--- | :--- | :--- |
| `assignment.py` | File | Refactored, PEP8-compliant Spark pipeline script. |
| `requirements.txt` | File | Contains Python environment dependencies. |
| `.gitignore` | File | Excludes cache, IDE files, and execution outputs. |
| `LICENSE` | File | MIT Open Source license text. |
| `Data/` | Folder | Input directory holding `Source.csv`. |
| `Output/` | Folder | Output directory containing Spark-generated CSV outputs. |
| `screenshots/` | Folder | Contains execution verification screenshots. |
| `docs/` | Folder | Visual diagrams of Spark architecture and execution DAG. |
| `assets/` | Folder | Brand graphics, including the repository banner. |

---

## 💻 Tech Stack & Prerequisites

Before running the project, ensure you have the following installed:

*   **Python:** Version `3.10` or higher.
*   **Java SE Development Kit (JDK):** Version `8` or `11` (required by Spark's execution engine).
*   **Apache Spark:** Version `3.5.x` pre-built for Hadoop.

---

## ⚙️ Installation & Environment Setup

### 1. Java Installation
Verify your Java installation:
```bash
java -version
```
> [!IMPORTANT]
> If Java is not installed, download **OpenJDK 11** or **Oracle JDK 11** and ensure the `JAVA_HOME` environment variable points to the installation directory.

### 2. PySpark Installation
Set up a Python virtual environment and install the required dependencies:
```bash
# Clone the repository
git clone https://github.com/Navneet9099/Week_6_Task_Spark_Celebal.git
cd Week_6_Task_Spark_Celebal

# Create a virtual environment
python -m venv venv
source venv/Scripts/activate # On Windows: venv\Scripts\activate

# Install requirements
pip install -r requirements.txt
```

---

## 🚀 Running the Script

To execute the data processing pipeline locally, run:
```bash
python assignment.py
```

### Script Execution Logic:
The script loads the CSV file, configures Spark logging to `WARN` (hiding verbose system info), runs the filtering condition, outputs a preview to the terminal, and writes the results to `Output/filtered_data/`.

---

## 📊 Dataset Description

The pipeline processes transaction logs with the following schema:

| Column Name | Data Type | Description |
| :--- | :--- | :--- |
| `user_id` | Integer | Unique identifier for the customer. |
| `product_id` | String | Unique identifier for the product. |
| `category` | String | Product segment (e.g., Electronics, Clothing). |
| `price` | Integer | Current sale price. |
| `base_price` | Integer | Original base price of the item. |
| `status` | String | Order transaction state (Completed, Pending, Cancelled). |
| `amount` | Integer | Total transactional amount. |
| `region` | String | Geographic area (North, South, East, West). |
| `priority` | String | Execution priority level (High, Medium, Low). |
| `old_name` | String | Internal legacy product designation. |

---

## 🛡️ CSV vs Parquet: A Quick Comparison

When scaling data pipelines, format selection is critical:

*   **CSV (Comma Separated Values):** A row-based, human-readable text format. It does not support schema enforcement, statistics, or compression out-of-the-box. Reading requires parsing the entire file.
*   **Parquet:** A columnar, binary storage format. It stores metadata, min/max statistics per page, and supports dictionary encoding and compression (Snappy, Gzip). It is highly optimized for analytical queries (OLAP) as Spark can skip irrelevant columns and row-groups.

---

## 📸 Output & Execution Screenshots

### Terminal Pipeline Preview

*(Below is an example of the execution output showing logging checkpoints and the filtered DataFrame)*

```text
2026-07-26 19:19:20 [INFO] Initializing Apache Spark Session...
2026-07-26 19:19:22 [INFO] Spark Session successfully created.
2026-07-26 19:19:23 [INFO] Ingesting source dataset from path: Data/Source.csv
2026-07-26 19:19:23 [INFO] Source schema loaded:
root
 |-- user_id: integer (nullable = true)
 |-- product_id: string (nullable = true)
 |-- category: string (nullable = true)
 |-- price: integer (nullable = true)
 |-- base_price: integer (nullable = true)
 |-- status: string (nullable = true)
 |-- amount: integer (nullable = true)
 |-- region: string (nullable = true)
 |-- priority: string (nullable = true)
 |-- old_name: string (nullable = true)

2026-07-26 19:19:24 [INFO] Applying filtration logic: (region == 'North') OR (priority == 'High')...
2026-07-26 19:19:25 [INFO] Filtered dataset has 3 matching records.

================================================================================
FILTERED RECORDS PREVIEW
================================================================================
+-------+----------+-----------+-----+----------+---------+------+------+--------+--------+
|user_id|product_id|category   |price|base_price|status   |amount|region|priority|old_name|
+-------+----------+-----------+-----+----------+---------+------+------+--------+--------+
|101    |P001      |Electronics|55000|55000     |Completed|55000 |North |High    |Phone   |
|104    |P004      |Clothing   |2000 |2000      |Completed|2000  |North |High    |Tshirt  |
|106    |P006      |Electronics|32000|32000     |Completed|32000 |North |High    |Monitor |
+-------+----------+-----------+-----+----------+---------+------+------+--------+--------+
================================================================================

2026-07-26 19:19:26 [INFO] Writing filtered records to output destination: Output/filtered_data
2026-07-26 19:19:27 [INFO] Pipeline executed and completed successfully.
2026-07-26 19:19:27 [INFO] Stopping Apache Spark Session...
2026-07-26 19:19:27 [INFO] Spark Session stopped.
```

---

## 🎓 Learning Outcomes & Skills Applied

*   **Spark Core Engine Config:** Tuning shuffle partitions (`spark.sql.shuffle.partitions`) and log level controls.
*   **Data Ingestion:** Utilizing auto-schema inference and header parameters.
*   **Column Expressions:** Structuring compound conditions using bitwise operators (`|`, `&`) on PySpark Columns.
*   **ETL Architecture:** Writing output to disk using overwrite save modes.

---

## 🚀 Future Roadmap & Improvements

- [ ] Add unit tests using `pytest` and `pyspark.testing.utils`.
- [ ] Migrate file ingestion from CSV to **Apache Parquet** format for optimization.
- [ ] Integrate **Delta Lake** tables to support ACID transactions and schema evolution.
- [ ] Deploy script to **Azure Databricks** or **AWS EMR** as a scheduled job.

---

## 📄 License
This project is open-source and licensed under the [MIT License](LICENSE).

## 👤 Author
**Navneet**
*   Data Engineering Intern at Celebal Technologies.
*   [GitHub Profile](https://github.com/Navneet9099)

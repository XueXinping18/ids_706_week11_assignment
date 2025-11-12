# PySpark Data Processing Pipeline - Week 11 Assignment
---

## Dataset Description

**Source:** NYC Taxi Trip Records (Yellow Cab)  
**Format:** Parquet files stored in Databricks Catalog  
**Size:** 1.2 GB  
**Total Records:** 61,477,542 records  
**Time Period:** January 2024 - September 2025 (21 months)  
**Storage Location:** Databricks Catalog (`workspace.default.taxidata`)

The dataset contains comprehensive taxi trip records from NYC Yellow Cabs, including:
- Pickup and dropoff timestamps and locations
- Trip distances and durations
- Fare amounts, tips, tolls, and total charges
- Payment types (credit card, cash, etc.)
- Passenger counts and vendor information

This dataset is ideal for distributed processing with PySpark due to its size (>1 GB) and structure, allowing for analysis of transportation patterns, revenue trends, and operational efficiency across 21 months of operations.

---

## Performance Analysis

### Query Optimization Strategies

Throughout this pipeline, I implemented several critical optimization strategies to maximize query performance on this 1+ GB dataset. The most impactful optimization was applying filters early in the transformation chain, before any aggregations or joins. By filtering out invalid records (trips with distance ≤ 0, fare ≤ 0, passenger count outside valid range, and null timestamps) in Section 2, I reduced the dataset by approximately 19% (from 77M to 62M records) before performing any expensive operations. This demonstrates the principle of "predicate pushdown," where Spark's Catalyst optimizer automatically pushes filter conditions down to the data source level, minimizing the amount of data that needs to be read into memory and processed. The .explain() output in Section 7 clearly shows this optimization in action, with the optimized query executing 1.24x faster (1.5 seconds vs 1.21 seconds) by filtering null VendorID values before the aggregation rather than after. Additional optimizations included column pruning (selecting only necessary columns in transformations), appropriate use of coalesce(1) when writing small result sets to avoid creating many small files, and leveraging Parquet's columnar format for efficient column-based queries.

### Performance Bottlenecks Identified

Through detailed analysis of execution plans and timing measurements, I identified several performance bottlenecks in this pipeline. The primary bottleneck was shuffle operations required by groupBy aggregations in Section 4, particularly for the monthly and hourly statistics which processed the full 62M records. These shuffles are visible in the query execution plans as "Exchange" nodes and are unavoidable for distributed aggregations, but were minimized by ensuring filters reduced data volume beforehand. The join operation in Section 6, which enriched trip data with hourly statistics, required a shuffle but benefited from Spark's broadcast join optimization since the hourly_stats DataFrame was relatively small (24 rows). Timing analysis revealed that operations without caching were consistently slower for repeated queries on the same filtered data - for instance, queries on trips with distance > 5 miles took 0.86 seconds and 0.98 seconds without caching. The serverless compute environment, while convenient, prevented the use of explicit .cache() operations which would have further improved performance for iterative operations. Another notable bottleneck was the initial data loading and counting operations which took significant time due to the 1.2 GB dataset size, emphasizing the importance of lazy evaluation in Spark.

### Optimization Techniques Applied and Results

To optimize the pipeline for maximum efficiency, I employed multiple complementary techniques. First, I consistently placed filters at the earliest possible point in the transformation chain, demonstrating this with the Section 7 comparison where filtering before aggregation yielded an 24% performance improvement (1.5s vs 1.21s). Second, I utilized column pruning throughout the pipeline by selecting only necessary columns before expensive operations, reducing memory footprint and shuffle data size. For instance, in the join operation, I selected only 5-6 essential columns rather than carrying all 20+ columns through the join. Third, I leveraged Parquet's columnar storage format which enabled predicate pushdown and column pruning at the storage layer itself. Fourth, I used appropriate partitioning strategies: maintaining the original 21-file partitioning through early pipeline stages to avoid unnecessary repartitioning, then using coalesce(1) only when writing final small result sets. The lazy evaluation demonstration in Section 9 clearly showed the power of Spark's optimization - defining transformations took only 0.0007 seconds (essentially instant) while executing actions took 0.3-0.8 seconds each. The most dramatic optimization result came from the filter placement comparison: by moving a simple null check before the aggregation instead of after, execution time improved from 1.5 to 1.21 seconds.

---

## Key Findings from Data Analysis

### Trip Patterns and Temporal Trends
- **Peak Demand Hours:**
  - Highest trip volume at **6 PM (4,430,740 trips)**, followed by **5 PM (4,284,359)** and **4 PM (3,972,534)**.
  - Lowest volume at **4 AM (287,142 trips)**.
  - Late-night (12–1 AM) still shows robust activity (~**1.63M** trips at midnight).
- **Hourly Fare Patterns:**
  - **Early morning (4–6 AM)** fares are highest:
    - **5 AM:** ~$28.38
    - **4 AM:** ~$23.77
  - Daytime fares stabilize around **$18–$21**.
- **Weekday vs Weekend:**
  - **Weekdays:** **44.96M trips**, avg fare **$19.68**, avg tip **$3.72**; avg duration **17.13 min**.
  - **Weekends:** **16.52M trips**, avg fare **$19.47**, avg tip **$3.53**; avg duration **15.53 min**.
- **Seasonality (2024):**
  - Mid-year strength; e.g., **Oct 2024: 3.30M trips**, avg fare **$20.41**.
  - Avg speeds **~10–12 mph**, durations **~15–18 min** across months.

### Financial and Revenue Insights
- **Scale:**
  - ~**61.48M** trips total; approx **$1.206B** in revenue.
- **Payment Types:**
  - **Credit Card (type 1):** **52.02M trips**, **$1.019B** revenue, avg fare **$19.60**, avg tip **$4.33**.
  - **Cash (type 2):** **8.39M trips**, **$163.15M** revenue, avg fare **$19.45**, ~no tip.
  - Other categories (“no charge”, “dispute”, etc.) are negligible.
  - **Insight:** Card payments dominate and drive the **tip uplift**.
- **Fare Brackets:**
  - **< $10:** **17.44M trips** → **$127.77M**, avg tip **$1.88**.
  - **$10–$20:** **26.83M trips** → **$372.83M**, avg tip **$2.86**, avg distance **1.87 mi**.
  - **$20–$30:** **7.36M trips** → **$177.77M**, avg tip **$4.20**.
  - **$30–$50:** **5.35M trips** → **$205.80M**, avg tip **$6.65**.
  - **> $50:** **4.50M trips** → **$322.17M**, avg tip **$11.03**, avg distance **16.38 mi**.
  - **Insight:** **$10–$20** dominates by volume; **> $50** is rare but high revenue per trip.

### Operational Insights and Service Characteristics
- **Typical Trip Performance:**
  - Avg duration **15–18 min**; avg speed **10–12 mph** (NYC congestion-consistent).
- **Long-Distance Trips (>20 mi):**
  - Most frequent in **afternoon/evening (4–6 PM)**:
    - **4 PM:** 46,170 long trips
    - **5 PM:** 43,368
    - **6 PM:** 41,544
  - Characteristics: avg distance **~24 mi**, avg fare **$92–$95**, duration **~45–73 min** depending on hour.
- **Efficiency Patterns:**
  - **Early morning premium:** High fares at **4–6 AM** with low volume → likely **airport/longer runs** + low congestion.
  - **Afternoon congestion:** Highest throughput but **lower speeds** and more moderate fares.

---

## Technologies Used

- **PySpark 4.0.0** - Distributed data processing framework
- **Python 3.x** - Primary programming language
- **Databricks Community Edition** - Cloud-based Spark platform
- **Databricks Serverless Compute** - Managed compute infrastructure
- **Delta Lake** - ACID transaction storage layer (Databricks Catalog)
- **Parquet** - Columnar storage format for efficient data access
- **Apache Spark SQL** - SQL query interface for structured data processing

---

## Screenshots

### 1. Query Execution Plan - Unoptimized Query
*Filter applied AFTER aggregation (less efficient)*

![Unoptimized Query Execution Plan](screenshots/unoptimized.png)

---

### 2. Query Execution Plan - Optimized Query
*Filter applied BEFORE aggregation (more efficient)*

![Optimized Query Execution Plan](screenshots/optimized.png)

**[INSERT YOUR OPTIMIZED EXPLAIN PLAN SCREENSHOT HERE]**

---

### 3. Successful Pipeline Execution
*Final summary showing completed pipeline with key statistics*

![Pipeline Success](screenshots/successful_execution.png)

---

### 4. Spark UI - Query Details
*DAG visualization and query details from Databricks Spark UI*

![Spark UI Query Details](screenshots/query_detail_view.png)

---

## Project Structure
```
week11-pyspark-assignment/
├── IDS706-Spark.html                  # HTML export of complete notebook
├── IDS706-Spark.ipynb                 # Jupyter notebook (if exported)
├── README.md                          # This file
└── screenshots/
    ├── 1_unoptimized_explain.png      # Unoptimized query execution plan
    ├── 2_optimized_explain.png        # Optimized query execution plan
    ├── 3_pipeline_complete.png        # Successful pipeline execution
    └── 4_spark_ui.png                 # Spark UI query details
```

---

## How to Run

### Prerequisites
- Databricks account (Community Edition or higher)
- Data uploaded to Databricks Catalog as `default.taxidata`

### Execution Steps
1. Upload the HTML file or notebook to Databricks workspace
3. Attach notebook to a cluster (Serverless or traditional compute)
4. Run all cells sequentially from Section 1 through Section 11

### Output Files
- `monthly_stats.parquet` - Monthly aggregated statistics
- `hourly_analysis.parquet` - Hourly pattern analysis
- `monthly_stats_csv/` - CSV export for Excel analysis
- Note: the outputs are not uploaded to the github repository for space reason. 

---

## Lessons Learned

### Technical Insights

1. **Serverless has trade-offs:** While serverless compute simplifies infrastructure management, it restricts certain optimizations like explicit caching. For production workloads requiring fine-grained control, traditional clusters may be preferable.

2. **Parquet is powerful:** The columnar storage format automatically enabled predicate pushdown and column pruning, making it ideal for analytical workloads where queries often filter and select specific columns.

3. **Lazy evaluation enables optimization:** Spark's lazy evaluation allowed the Catalyst optimizer to analyze the entire pipeline before execution, reordering operations for maximum efficiency.

### Practical Takeaways
1. Always filter data as early as possible in the pipeline
2. Use .explain() to understand and verify query optimization
3. Leverage Parquet for analytical workloads on large datasets
4. Monitor Spark UI to identify bottlenecks and shuffle operations
5. Consider the trade-offs between serverless and traditional compute for your use case

## References

- NYC Taxi & Limousine Commission: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
---


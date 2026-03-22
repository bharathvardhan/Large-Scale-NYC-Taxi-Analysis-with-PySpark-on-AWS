# Large-Scale NYC Taxi Analysis with **PySpark** on **AWS**

[![PySpark](https://img.shields.io/badge/PySpark-3776AB?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)
[![Amazon Web Services](https://img.shields.io/badge/AWS-232F3E?style=flat&logo=amazonaws&logoColor=white)](https://aws.amazon.com/)
[![Amazon Athena](https://img.shields.io/badge/Amazon%20Athena-8C4FFF?style=flat&logo=amazonaws&logoColor=white)](https://aws.amazon.com/athena/)
[![Amazon S3](https://img.shields.io/badge/Amazon%20S3-569A31?style=flat&logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)

This folder is **HW3 Question 3** (35 pts): run **PySpark** on **Amazon Web Services** using **Amazon Athena** (serverless Spark) and **Amazon S3** for storage—processing **NYC TLC** taxi trip data (small + large samples).

> **Primary stack:** **PySpark DataFrames** · **AWS (Athena + S3)** · NYC taxi trips + zone lookup

---

## Technology

| Piece | Role |
|--------|------|
| **PySpark** | DataFrame API (`filter`, `join`, `groupBy`, `agg`, `withColumn`, …) — all logic in `q3.ipynb`. |
| **Amazon Athena** | Run the notebook / Spark jobs (serverless; pay per use). |
| **Amazon S3** | Store outputs (CSV parts) from the **large** run; you download and submit. |

---

## Deliverables (Gradescope)

| File | Description |
|------|-------------|
| **`q3.ipynb`** | Completed PySpark notebook (from Athena export). |
| **`q3_output_large.csv`** | CSV from **`most_freq_peak_hour_fares`** on the **large** dataset only — **no manual edits**. |

Follow the course naming rules exactly.

---

## AWS setup process (summary)

Full step-by-step instructions with screenshots are in the **HW3 setup guide PDF** under **“Q3 AWS Setup Guide”** (same document as Q1 Docker / Q2 Databricks). Below is the **workflow** you should follow.

### 1. Account & console

1. Use **AWS Academy** (Learner Lab) as described in the course email / Canvas — **not Safari** for Academy; **Chrome** (or **Firefox**) is recommended for AWS.
2. Open the **Learner Lab**, **Start Lab**, wait until AWS status is **green**, then open the **AWS Management Console**.

### 2. Region (**critical**)

- Set region to **US East (N. Virginia) — `us-east-1`** everywhere (console top-right).
- **Both datasets are in N. Virginia.** Using other regions can break the assignment and cause **data transfer charges**.
- Do **not** leave the default on **Oregon** or other regions.

### 3. Amazon S3 — output bucket

1. Open **S3** → **Create bucket**.
2. **Bucket name:** `cse6242-<your_GT_username>` (example: `cse6242-gburdell3`). Names must be globally unique.
3. **Region:** **US East (N. Virginia)**.
4. Create the bucket; you’ll write Spark output here (path set in `main()` in the notebook).

### 4. Amazon Athena — Spark workgroup & notebook

1. Open **Athena** → **Workgroups** → **Create workgroup**.
2. Confirm region **N. Virginia**.
3. **Analytics engine:** **Apache Spark**.
4. **Spark version:** choose **3.0** so **notebooks** work. (**Spark 3.5** in Athena does **not** support notebooks — avoid the default if that’s still the case in your console.)
5. **Additional settings:** use **custom settings** and the **`LabRole`** IAM role (as in the setup guide).
6. **Import** the course **`q3.ipynb`** skeleton into the workgroup (**Import file**).
7. Run the startup cells (**PySpark** imports, then **`sc`** / Spark session as provided).

### 5. Code, run on large data, export

1. Implement all graded functions in **`q3.ipynb`** (see tasks below).
2. Set **`main()`** (or the provided line) to your **S3 bucket** and output prefix for the **large** run.
3. Run **`main()`** on the **large** dataset (already wired in the skeleton). Output appears under S3 as CSV part-files (e.g. `part-0000-....csv`).
4. **Download** that file, **rename** to **`q3_output_large.csv`**, and submit **without editing contents**.
5. **Export** the notebook: **Notebook Explorer** → your notebook → **Actions** → **Export File**.

### 6. Browser / cookies

- If the Athena notebook won’t load, allow **third-party cookies** (per homework note).

### 7. AWS Academy issues

- Post in the **AWS Setup** Ed thread if Learner Lab or credentials fail.

---

## Data & skeleton behavior

- **`load_data()`** returns two DataFrames: **`trips`** (one row per trip) and **`zones`** (LocationID → zone info), joinable to **`PULocationID` / `DOLocationID`**.
- You work on **small** and **large** samples in AWS; **Gradescope** expects outputs from the **large** run for the CSV.

---

## Tasks (point breakdown)

| Pts | Function / item | Summary |
|-----|-----------------|---------|
| 0 | AWS environment | Follow setup guide (not graded). |
| 1 | `user()` | Return your **GT username** as a string. |
| 3 | `trip_statistics(trips)` | Stats on **`trip_distance`**: count, mean, stddev, min, max → schema **`(summary, trip_distance)`**. |
| 5 | `busiest_hour(trips)` | Hour **0–23** with **max** trip count → **`(hour, trip_count)`** (single row). |
| 5 | `most_freq_pickup_locations(trips)` | Top **10** **`PULocationID`** by trips → **`(PULocationID, trip_count)`**. |
| 6 | `avg_trip_distance_and_duration(trips)` | Per hour **0–23**: avg distance & avg duration **in minutes** (÷ 60). Valid trip: **non-null timestamps**, **`trip_distance` > 0**. → **`(hour, avg_trip_distance, avg_trip_duration)`** (24 rows). |
| 10 | `most_freq_peak_hour_fares(trips, zones)` | Peak: **7 ≤ hour < 9** and **16 ≤ hour < 19**. Top **10** routes (**PU**, **DO**), **PU ≠ DO**, with zone names, **`trip_count`**, **`avg_total_fare`** from **`total_amount`**, rounded to **2** decimals. → **`(PULocationID, PUZone, DOLocationID, DOZone, trip_count, avg_total_fare)`**. |
| 5 | `q3_output_large.csv` | Output of **`most_freq_peak_hour_fares`** on the **large** dataset. |

---

## Important rules (autograder)

| Rule | Detail |
|------|--------|
| **No `spark` in your functions** | Autograder has no `SparkSession` in scope — **do not** use `spark` inside exported functions. |
| **No extra imports** | Only what the skeleton imports. |
| **Keep `#export`** | Required for export. |
| **No `.rdd()`** | Use DataFrames only; RDD can break Gradescope. |
| **No debug output** | Remove extra **`print`**, **`display`**, **`show()`** in graded cells. |
| **Parameters & schema** | Keep function signatures and **output column names/order** as specified. |
| **Don’t overwrite input DataFrames** | Avoid side effects that break rounding / reuse. |
| **Return DataFrames** | Always return a DataFrame from each function. |
| **Output CSV** | **Do not** hand-edit **`q3_output_large.csv`** — use the file produced from S3. |

---

## Local vs AWS

- **`q3.ipynb`** is meant to run in **Athena** with the provided **`load_data()`** and Spark context. Running locally may fail if **`spark`** / data paths are missing — that’s expected.

---

## Reference document

| Document | Content |
|----------|---------|
| **HW3 setup guide (PDF)** | **Q3 AWS Setup Guide** — Academy, S3 bucket, Athena workgroup (Spark **3.0**), import notebook, export. |

---

## GitHub: show **AWS** & **PySpark**

The repo **language** bar may only show **Python** (from `.ipynb`). Add **Topics** such as:  
`pyspark`, `apache-spark`, `amazon-web-services`, `aws`, `amazon-athena`, `amazon-s3`, `nyc-taxi`, `cse6242`.

---

## Version

Instructions follow **HW3 Version 0** (see course PDF). Check **Ed** / Canvas for updates.

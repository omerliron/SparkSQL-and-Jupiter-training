# Spark SQL on local Python – Simpsons exercise

Answers to the Spark SQL exercise on the Kaggle Simpsons dataset, run locally on Windows with PySpark in a Jupyter notebook.

The full notebook, with all the code and outputs, is here: [SparkSQL-Simpsons.ipynb](SparkSQL-Simpsons.ipynb)

## Setup

Create the Spark session:

```python
import os, sys

os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk-21.0.12.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("PySpark-jupyter-demo") \
    .config("spark.driver.host", "127.0.0.1") \
    .getOrCreate()
```

Load the script lines table (from the exercise):

```python
df_lines = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/omerl/pyspark/simpsons/simpsons_script_lines.csv")
df_lines.createOrReplaceTempView("lines_table")
```

### New tables

Questions 2 and 4, and my own question, need two more tables, so here is the code that creates them:

```python
df_locations = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/omerl/pyspark/simpsons/simpsons_locations.csv")
df_locations.createOrReplaceTempView("locations_table")
```

```python
df_episodes = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/omerl/pyspark/simpsons/simpsons_episodes.csv")
df_episodes.createOrReplaceTempView("episodes_table")
```

---

## 1. The first 50 locations that have the word "Springfield" in them (ignoring case)

```python
spark.sql("""
SELECT * FROM locations_table
WHERE lower(name) LIKE '%springfield%'
LIMIT 50
""").show(50, False)
```

![Springfield locations](images/q1_springfield.png)

---

## 2. 20 quotes from any place that has "Jerusalem" in its name (JOIN)

`lines_table` is joined with `locations_table` on the location id, and the location name is matched case-insensitively.

```python
spark.sql("""
SELECT l.raw_text, loc.name AS location_name
FROM lines_table l
JOIN locations_table loc ON l.location_id = loc.id
WHERE lower(loc.name) LIKE '%jerusalem%'
LIMIT 20
""").show(20, False)
```

![Jerusalem quotes](images/q2_jerusalem.png)

---

## 3. The 20 most used locations, with the number of lines spoken in them (GROUP BY)

```python
spark.sql("""
SELECT raw_location_text AS location, count(*) AS lines_count
FROM lines_table
WHERE raw_location_text IS NOT NULL
GROUP BY raw_location_text
ORDER BY lines_count DESC
LIMIT 20
""").show(20, False)
```

![Most used locations](images/q3_top_locations.png)

---

## 4. The seasons with the highest average IMDb rating

For each season: the season number, the number of episodes and the average rating, from highest to lowest.

```python
spark.sql("""
SELECT season, count(*) AS num_episodes, round(avg(cast(imdb_rating AS DOUBLE)), 2) AS avg_rating
FROM episodes_table
WHERE try_cast(imdb_rating AS DOUBLE) IS NOT NULL
GROUP BY season
ORDER BY avg_rating DESC
""").show(50, False)
```

![Average rating per season](images/q4_season_ratings.png)

Season 5 has the highest average rating (8.34), followed by seasons 7 and 6.

---

## 5. My own question: what are the 10 episodes with the highest IMDb rating?

```python
spark.sql("""
SELECT title, season, imdb_rating
FROM episodes_table
WHERE try_cast(imdb_rating AS DOUBLE) IS NOT NULL
ORDER BY cast(imdb_rating AS DOUBLE) DESC
LIMIT 10
""").show(10, False)
```

![Top 10 episodes](images/q5_top_episodes.png)

The top two episodes, "You Only Move Twice" and "Homer's Enemy", are tied at 9.2.

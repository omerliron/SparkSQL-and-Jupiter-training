# Spark SQL on local Python – Simpsons exercise

The full notebook, with all the code and results, is here: [SparkSQL-Simpsons.ipynb](SparkSQL-Simpsons.ipynb)

## New tables

```python
df_locations = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/omerl/pyspark/simpsons/simpsons_locations.csv")
df_locations.createOrReplaceTempView("locations_table")

df_episodes = spark.read.format("com.databricks.spark.csv").options(header='true') \
    .load("C:/Users/omerl/pyspark/simpsons/simpsons_episodes.csv")
df_episodes.createOrReplaceTempView("episodes_table")
```

## 1. First 50 locations with "Springfield" in them (ignoring case)

```python
spark.sql("""
SELECT * FROM locations_table
WHERE lower(name) LIKE '%springfield%'
LIMIT 50
""").show(50, False)
```

## 2. 20 quotes from any place with "Jerusalem" in its name (JOIN)

```python
spark.sql("""
SELECT l.raw_text, loc.name AS location_name
FROM lines_table l
JOIN locations_table loc ON l.location_id = loc.id
WHERE lower(loc.name) LIKE '%jerusalem%'
LIMIT 20
""").show(20, False)
```

## 3. The 20 most used locations, with the count of lines spoken in them (GROUP BY)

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

## 4. Seasons with the highest average IMDb rating

```python
spark.sql("""
SELECT season, count(*) AS num_episodes, round(avg(cast(imdb_rating AS DOUBLE)), 2) AS avg_rating
FROM episodes_table
WHERE try_cast(imdb_rating AS DOUBLE) IS NOT NULL
GROUP BY season
ORDER BY avg_rating DESC
""").show(50, False)
```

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

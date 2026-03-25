# Databricks notebook source
import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

def fetch_all_characters():
    url = "https://swapi.dev/api/people/"
    characters = []
    while url:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        characters.extend(data["results"])
        url = data.get("next")
        print(f"Fetched {len(characters)} characters so far...")
    return characters

print("Fetching Star Wars characters from SWAPI...")
characters = fetch_all_characters()
print(f"Total characters fetched: {len(characters)}")

# COMMAND ----------

records = [
    {"name": c["name"], "height": c["height"], "birth_year": c["birth_year"]}
    for c in characters
]

schema = StructType([
    StructField("name", StringType(), True),
    StructField("height", StringType(), True),
    StructField("birth_year", StringType(), True),
])

df = spark.createDataFrame(records, schema=schema)
df.write.mode("overwrite").saveAsTable("jenn_ai_dev_kit_swapi.raw.characters")
print(f"Successfully inserted {df.count()} characters into jenn_ai_dev_kit_swapi.raw.characters")

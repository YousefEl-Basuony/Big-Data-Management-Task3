"""
Big Data Management - Task 3
Student grades analysis with Apache Spark (PySpark)

Dataset: "Student Scores" - 2000 students, seven subject scores out of 100.
Source : https://www.kaggle.com/datasets/mexwell/student-scores
         (downloaded from the public mirror
          https://github.com/isabellamalek/Student-Scores-Regression)

Run from this folder with:  python3 task3_spark.py
"""

import os
import functools

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round as spark_round

DATA_PATH = "data/student-scores.csv"
OUTPUT_DIR = "output/high_achievers"

# The seven subject columns of the dataset, each scored out of 100.
SUBJECTS = [
    "math_score", "history_score", "physics_score", "chemistry_score",
    "biology_score", "english_score", "geography_score",
]


def show_wide(dataframe, rows, parts=3):
    """The dataset has 18 columns, so the table is printed in a few parts to keep it readable."""
    cols = dataframe.columns
    size = (len(cols) + parts - 1) // parts
    for start in range(0, len(cols), size):
        dataframe.select(cols[start:start + size]).show(rows, truncate=False)


def banner(number, title):
    """Print a clear header before every step so the output is easy to follow."""
    print("\n" + "=" * 74)
    print("STEP {}: {}".format(number, title))
    print("=" * 74)


# ----------------------------------------------------------------------
# Step 1: create the SparkSession
# ----------------------------------------------------------------------
banner(1, "Create the SparkSession")
spark = (
    SparkSession.builder
    .appName("Task 3 - Student Grades")
    .master("local[*]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("SparkSession created.")
print("Spark version   :", spark.version)
print("Application name:", spark.sparkContext.appName)
print("Master          :", spark.sparkContext.master)


# ----------------------------------------------------------------------
# Step 2: load the CSV file into a DataFrame
# ----------------------------------------------------------------------
banner(2, "Load the CSV file into a DataFrame")
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(DATA_PATH)
)
print("File loaded  :", DATA_PATH)
print("Columns count:", len(df.columns))
print("Columns      :")
for i in range(0, len(df.columns), 6):
    print("   ", ", ".join(df.columns[i:i + 6]))

# The dataset stores seven separate subject scores for every student.
# The student's overall grade is the average of those seven subjects (out of 100).
total_expr = functools.reduce(lambda a, b: a + b, [col(s) for s in SUBJECTS])
df = df.withColumn("grade", spark_round(total_expr / len(SUBJECTS), 2))
print('New column "grade" added = average of the seven subject scores (0-100).')


# ----------------------------------------------------------------------
# Step 3: display all records
# ----------------------------------------------------------------------
banner(3, "Display all records")
print("Total rows in the DataFrame:", df.count())
print("Showing the first 20 rows, every column (the table is split in three parts):")
show_wide(df, 20)


# ----------------------------------------------------------------------
# Step 4: display the schema
# ----------------------------------------------------------------------
banner(4, "Display the schema")
df.printSchema()


# ----------------------------------------------------------------------
# Step 5: filter the students whose grade is 80 or more
# ----------------------------------------------------------------------
banner(5, "Filter students with grade >= 80")
high_achievers = df.filter(col("grade") >= 80)
print("Students with grade >= 80:", high_achievers.count())
print("Showing the first 10 of them, every column:")
show_wide(high_achievers, 10)


# ----------------------------------------------------------------------
# Step 6: count the total number of students
# ----------------------------------------------------------------------
banner(6, "Count the total number of students")
total_students = df.count()
print("Total number of students (all rows)      :", total_students)
print("Number of students with grade >= 80      :", high_achievers.count())


# ----------------------------------------------------------------------
# Step 7: average grade
# ----------------------------------------------------------------------
banner(7, "Average grade")
avg_all = df.select(spark_round(avg("grade"), 2)).first()[0]
avg_high = high_achievers.select(spark_round(avg("grade"), 2)).first()[0]
print("Average grade of ALL students            :", avg_all)
print("Average grade of students with grade >= 80:", avg_high)
print()
print("The same values using groupBy for a check:")
df.withColumn("above_80", col("grade") >= 80) \
  .groupBy("above_80") \
  .agg(spark_round(avg("grade"), 2).alias("average_grade")) \
  .orderBy("above_80") \
  .show(truncate=False)


# ----------------------------------------------------------------------
# Step 8: display names and grades only
# ----------------------------------------------------------------------
banner(8, "Display names and grades only")
names_and_grades = high_achievers.select("first_name", "last_name", "grade")
print("Selected columns only: first_name, last_name, grade")
names_and_grades.show(20, truncate=False)


# ----------------------------------------------------------------------
# Step 9: save the filtered results to a CSV file
# ----------------------------------------------------------------------
banner(9, "Save the filtered results to a CSV file")
(
    high_achievers
    .coalesce(1)                 # write the result as a single CSV file
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(OUTPUT_DIR)
)
print("Filtered results saved to:", OUTPUT_DIR)
print("Files written:")
for name in sorted(os.listdir(OUTPUT_DIR)):
    if not name.endswith(".crc"):   # .crc files are checksums Hadoop writes next to each file
        print("   ", name)

# Read the saved file back to prove that the save worked.
saved = spark.read.csv(OUTPUT_DIR, header=True, inferSchema=True)
print("Rows read back from the saved CSV:", saved.count())
saved.select("first_name", "last_name", "grade").show(5, truncate=False)

spark.stop()
print("\nDone. SparkSession stopped.")

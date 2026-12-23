# Big Data Management - Task 3

Analysing a real students dataset with **Apache Spark (PySpark)**: load the data, show it,
filter the students whose grade is 80 or more, count them, average their grades and save the
result to a CSV file.

Course: Big Data Management (Idarat Al-Bayanat Al-Dakhma) - Task 3, 10 marks.

## Dataset

**Student Scores** - 2,000 students, 18 columns: personal details and seven subject scores
out of 100 (math, history, physics, chemistry, biology, english, geography).

* Published on Kaggle: https://www.kaggle.com/datasets/mexwell/student-scores
* Downloaded from this public mirror (Kaggle asks for an account):
  https://github.com/isabellamalek/Student-Scores-Regression
* The copy used here is `data/student-scores.csv` (MD5 `d3f881e2feb262e7cbad4925695ea60e`).

The dataset has no single grade column, so the script computes the overall **grade** of a
student as the average of the seven subject scores, out of 100.

## The nine steps

| Step | What the script does |
| ---- | -------------------- |
| 1 | Create the `SparkSession` (local mode) |
| 2 | Load `data/student-scores.csv` into a DataFrame (header + schema inference) and add the `grade` column |
| 3 | Display the records (`df.show()`, printed in three parts because the table is 18 columns wide) |
| 4 | Display the schema (`printSchema()`) |
| 5 | Filter the students with `grade >= 80` |
| 6 | Count the total number of students |
| 7 | Average grade |
| 8 | Display the names and grades only |
| 9 | Save the filtered result to a CSV file |

Steps 6 and 7 are printed twice on purpose - once for **all** students and once for the
**filtered** group - so both readings of the question are covered. Step 7 recomputes the same
numbers with `groupBy` as a check.

## Results

| Measure | All students | Grade >= 80 only |
| ------- | ------------ | ---------------- |
| Number of students | 2,000 | 1,154 |
| Average grade | 80.98 | 84.98 |

## Screenshots of the run

**Step 1 - Create the SparkSession**

![Step 1](screenshots/step1.png)

**Step 2 - Load the CSV file into a DataFrame**

![Step 2](screenshots/step2.png)

**Step 3 - Display all records**

![Step 3](screenshots/step3.png)

**Step 4 - Display the schema**

![Step 4](screenshots/step4.png)

**Step 5 - Filter students with grade >= 80**

![Step 5](screenshots/step5.png)

**Step 6 - Count the total number of students**

![Step 6](screenshots/step6.png)

**Step 7 - Average grade**

![Step 7](screenshots/step7.png)

**Step 8 - Display names and grades only**

![Step 8](screenshots/step8.png)

**Step 9 - Save the filtered results to a CSV file**

![Step 9](screenshots/step9.png)

## How to run

```bash
pip install pyspark        # needs Java 11 or newer
python3 task3_spark.py
```

The same analysis is also in `Task3_Spark_Student_Grades.ipynb`, already executed with its
outputs.

## Files

```
task3_spark.py                       the PySpark script (the nine steps)
Task3_Spark_Student_Grades.ipynb     the same analysis as a notebook, with outputs
data/student-scores.csv              the dataset
report/Task3_Report.pdf              report with a screenshot of every step
screenshots/step1.png ... step9.png  the screenshots used in the report
output/high_achievers/               the CSV written by step 9
output/task3_output.txt              the complete text of the run
```

CSL7110 - Assignment 1  
ML with BigData 
Roll Number: M25CSA026  


# Overview

This repository contains the complete implementation for Assignment 1 of CSL7110 (Big Data Analytics), covering:

- Apache Hadoop & MapReduce (Q1–Q9)
- Apache Spark using PySpark (Q10–Q12)

The assignment demonstrates practical implementation and understanding of:

- HDFS commands and file management  
- MapReduce programming in Java  
- WordCount implementation  
- Performance tuning using split size parameter  
- Metadata extraction using Spark  
- TF-IDF computation and cosine similarity  
- Graph-style author influence analysis  

All execution outputs and explanations are included in the submitted PDF file.

# Section 1: Apache Hadoop & MapReduce (Q1–Q9)

## Implemented File:
`WordCount_MapReduce.java`

### Topics Covered:

- **Q1:** Executed and verified default WordCount example.
- **Q2:** Explained Map phase input and output key/value types.
- **Q3:** Explained Reduce phase input and output key/value types.
- **Q4:** Replaced placeholders in WordCount implementation with correct Hadoop data types.
- **Q5:** Implemented `map()` function:
  - Removed punctuation
  - Converted text to lowercase
  - Used `StringTokenizer` to split words
- **Q6:** Implemented `reduce()` function to aggregate word counts.
- **Q7:** Executed WordCount on `200.txt` (Project Gutenberg dataset).
- **Q8:** Used HDFS commands and explained replication factor.
- **Q9:** Measured total execution time and experimented with:
mapreduce.input.fileinputformat.split.maxsize


---

## Hadoop Compilation & Execution

### Compile:


javac -classpath hadoop classpath -d wordcount_classes WordCount_MapReduce.java
jar -cvf WordCount.jar -C wordcount_classes/ .


### Run:


hadoop jar WordCount.jar /user/Satyam/200.txt output


### Merge Output:


hadoop fs -getmerge output output.txt


---

# 🔹 Section 2: Apache Spark (Q10–Q12)

## Implemented File:
`Spark_Assignment_Q10_Q12.py`

Dataset Used:
Project Gutenberg D184MB dataset

---

## Q10 – Book Metadata Extraction & Analysis

Extracted metadata using regular expressions:

- Title
- Release Date
- Year
- Language
- Encoding

Performed analysis:
- Number of books released per year
- Most common language
- Average title length

---

## Q11 – TF-IDF and Book Similarity

Steps implemented:

1. Text preprocessing:
   - Removed headers and footers
   - Converted to lowercase
   - Removed punctuation
   - Tokenized text
   - Removed stopwords

2. TF-IDF computation:
   - Term Frequency (TF)
   - Inverse Document Frequency (IDF)
   - Generated TF-IDF vectors

3. Cosine Similarity:
   - Normalized vectors
   - Computed similarity between books
   - Identified top 5 similar books to `10.txt`

---

## Q12 – Author Influence Network

Constructed a simplified author influence graph:

- Extracted author and release year
- Defined influence window of X = 5 years
- Created author-to-author edges
- Computed:
  - In-degree (number of influencing authors)
  - Out-degree (number of influenced authors)
- Identified top influential authors

---

# 🛠 Technologies Used

- Apache Hadoop 3.x  
- Apache Spark 3.x  
- Java 8  
- Python 3.x  
- Ubuntu (WSL)  
- HDFS  

---

#  Running Spark



spark-submit Spark_Assignment_Q10_Q12.py


---

#  Submission Note

- Repository is public as required.
- All screenshots, outputs, and explanations are included in the submitted PDF.
  
  **M25CSA026_CSL7110_Assignment1.pdf**

---

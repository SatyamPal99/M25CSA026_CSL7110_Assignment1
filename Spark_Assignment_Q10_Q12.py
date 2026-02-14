# ==============================================
# CSL7110 - Assignment 1
# Spark Section (Q10 to Q12)
# ==============================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.ml.feature import Tokenizer, StopWordsRemover
from pyspark.ml.feature import HashingTF, IDF, Normalizer

# -------------------------------------------------
# Create Spark Session
# -------------------------------------------------

spark = SparkSession.builder \
    .appName("CSL7110_Assignment") \
    .getOrCreate()

# -------------------------------------------------
# Load Gutenberg Dataset
# -------------------------------------------------

DATA_PATH = "/home/satyam/spark_input/*.txt"  # Change if needed

books_df = spark.read.text(DATA_PATH) \
    .withColumnRenamed("value", "text") \
    .withColumn("file_name", input_file_name())

# =================================================
# Q10 - Metadata Extraction and Analysis
# =================================================

print("========== Q10: Metadata Extraction ==========")

books_df = books_df.withColumn(
    "title",
    regexp_extract("text", r"(?i)^Title:\s*(.*)", 1)
)

books_df = books_df.withColumn(
    "release_date",
    regexp_extract("text", r"(?i)Release Date:\s*(.*)", 1)
)

books_df = books_df.withColumn(
    "year",
    regexp_extract("release_date", r"(\d{4})", 1).cast("int")
)

books_df = books_df.withColumn(
    "language",
    regexp_extract("text", r"(?i)^Language:\s*(.*)", 1)
)

books_df = books_df.withColumn(
    "encoding",
    regexp_extract("text", r"(?i)^Character set encoding:\s*(.*)", 1)
)

print("Books per year:")
books_df.groupBy("year").count().orderBy("year").show(10)

print("Most common language:")
books_df.groupBy("language").count().orderBy(desc("count")).show(5)

print("Average title length:")
books_df.filter(col("title") != "") \
    .select(avg(length("title")).alias("avg_title_length")) \
    .show()

# =================================================
# Q11 - TF-IDF and Book Similarity
# =================================================

print("========== Q11: TF-IDF and Similarity ==========")

clean_df = books_df.filter(
    ~col("text").contains("*** START") &
    ~col("text").contains("*** END")
)

clean_df = clean_df.withColumn(
    "clean_text",
    lower(regexp_replace("text", "[^a-zA-Z\\s]", ""))
)

tokenizer = Tokenizer(inputCol="clean_text", outputCol="words")
words_df = tokenizer.transform(clean_df)

remover = StopWordsRemover(inputCol="words", outputCol="filtered")
filtered_df = remover.transform(words_df)

hashingTF = HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=10000)
tf_df = hashingTF.transform(filtered_df)

idf = IDF(inputCol="rawFeatures", outputCol="tfidfFeatures")
idf_model = idf.fit(tf_df)
tfidf_df = idf_model.transform(tf_df)

normalizer = Normalizer(inputCol="tfidfFeatures", outputCol="normFeatures")
norm_df = normalizer.transform(tfidf_df)

book_vectors = norm_df.groupBy("file_name") \
    .agg(first("normFeatures").alias("features"))

target_book = book_vectors.filter(col("file_name").contains("10.txt")).collect()[0]

def cosine_similarity(v1, v2):
    return float(v1.dot(v2))

similarities = book_vectors.rdd.map(
    lambda x: (
        x.file_name,
        cosine_similarity(target_book.features, x.features)
    )
)

top5 = similarities.sortBy(lambda x: -x[1]).take(6)

print("Top 5 similar books to 10.txt:")
for book in top5:
    print(book)

# =================================================
# Q12 - Author Influence Network
# =================================================

print("========== Q12: Author Influence Network ==========")

author_df = books_df.withColumn(
    "author",
    regexp_extract("text", r"(?i)^Author:\s*(.*)", 1)
)

author_clean = author_df.filter(
    (col("author") != "") & col("year").isNotNull()
).select("author", "year")

X = 5

a1 = author_clean.alias("a1")
a2 = author_clean.alias("a2")

edges = a1.join(
    a2,
    (a1.author != a2.author) &
    (abs(a1.year - a2.year) <= X)
).select(
    a1.author.alias("author1"),
    a2.author.alias("author2")
)

print("Top 5 authors by In-Degree:")
edges.groupBy("author2").count().orderBy(desc("count")).show(5)

print("Top 5 authors by Out-Degree:")
edges.groupBy("author1").count().orderBy(desc("count")).show(5)

spark.stop()

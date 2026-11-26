from pyspark.sql.types import *

# Skema eksplisit (dipakai Soal 3 dan Soal 4). length.old/new diratakan oleh producer.
SCHEMA = StructType([
    StructField("eid", LongType()),        # id event (atau log_id untuk type=log)
    StructField("id", LongType()),
    StructField("type", StringType()),
    StructField("wiki", StringType()),
    StructField("server_name", StringType()),
    StructField("title", StringType()),
    StructField("namespace", IntegerType()),
    StructField("user", StringType()),     # IP anonim sudah di-hash
    StructField("anon", BooleanType()),
    StructField("bot", BooleanType()),
    StructField("minor", BooleanType()),
    StructField("timestamp", LongType()),  # epoch detik
    StructField("length_old", LongType()),
    StructField("length_new", LongType()),
    StructField("comment", StringType()),
])

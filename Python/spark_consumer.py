from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, lit, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

# 1. Créer SparkSession
spark = SparkSession.builder \
    .appName("KafkaConsumer") \
    .master("local[*]") \
    .getOrCreate()

# 2. Définir le schéma des messages JSON
schema = StructType([
    StructField("id_transaction", StringType()),
    StructField("type_transaction", StringType()),
    StructField("montant", DoubleType()),
    StructField("devise", StringType()),
    StructField("date", StringType()),
    StructField("lieu", StringType()),
    StructField("moyen_paiement", StringType()),
    StructField("details", StructType([
        StructField("produit", StringType()),
        StructField("quantite", IntegerType()),
        StructField("prix_unitaire", DoubleType())
    ])),
    StructField("utilisateur", StructType([
        StructField("id_utilisateur", StringType()),
        StructField("nom", StringType()),
        StructField("adresse", StringType()),
        StructField("email", StringType())
    ]))
])

# 3. Lire depuis Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "127.0.0.1:19092") \
    .option("subscribe", "tp-topic") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Convertir le message JSON en colonnes
df_parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")) \
              .select("data.*")

# 5. Transformer les données
df_transformed = df_parsed \
    .withColumn("montant_eur", when(col("devise") == "USD", col("montant") * 0.92).otherwise(col("montant"))) \
    .withColumn("date", to_timestamp(col("date"))) \
    .withColumn("timezone", lit("Europe/Paris")) \
    .filter(col("moyen_paiement") != "erreur") \
    .filter(col("utilisateur.adresse").isNotNull())

# 6. Afficher le résultat dans la console
query = df_transformed.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()

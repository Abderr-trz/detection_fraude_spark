"""
train_and_stream_spark_v2.py
=============================
Solution Spark MLlib SANS winutils.exe
Version avec foreachBatch (pas de checkpoint nécessaire)
"""

from pyspark.sql import SparkSession
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml import Pipeline
from pyspark.ml.functions import array_to_vector
from pyspark.sql.functions import (
    col, from_json, when, lit, 
    abs as spark_abs, current_timestamp
)
from pyspark.sql.types import *
from pathlib import Path
from loguru import logger
import sys
import json
from datetime import datetime

# Configuration logs
logger.remove()
logger.add(sys.stdout, format="<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | <level>{message}</level>")

# Chemins
if "src" in str(Path(__file__).parent):
    PROJECT_ROOT = Path(__file__).parent.parent.parent
else:
    PROJECT_ROOT = Path(__file__).parent

PROCESSED_DATA = PROJECT_ROOT / "data" / "processed" / "transactions_clean.parquet"

if not PROCESSED_DATA.exists():
    logger.error(f"❌ Fichier non trouvé: {PROCESSED_DATA}")
    logger.error(f"   Exécutez d'abord: python src\\02_data_processing\\data_cleaning.py")
    sys.exit(1)


# ==========================================
# PARTIE 1 : ENTRAÎNEMENT
# ==========================================

def train_fraud_model(spark):
    """Entraîner le modèle de détection de fraudes"""
    logger.info("="*60)
    logger.info("🚀 PARTIE 1 : ENTRAÎNEMENT DU MODÈLE")
    logger.info("="*60)
    
    logger.info(f"\n📂 Chargement des données...")
    df = spark.read.parquet(str(PROCESSED_DATA))
    count = df.count()
    logger.info(f"✅ {count:,} transactions chargées")
    
    logger.info(f"🔄 Conversion arrays → VectorUDT...")
    df = df.withColumn("features", array_to_vector(col("features")))
    
    logger.info(f"⚖️  Équilibrage du dataset...")
    fraud_df = df.filter(col('label') == 1)
    normal_df = df.filter(col('label') == 0)
    
    fraud_count = fraud_df.count()
    target_normal = fraud_count * 3
    normal_sampled = normal_df.sample(False, min(target_normal / normal_df.count(), 1.0), seed=42)
    
    balanced_df = fraud_df.union(normal_sampled)
    logger.info(f"   Ratio 1:3 - Total: {balanced_df.count():,} transactions")
    
    logger.info(f"✂️  Division train/test...")
    train_df, test_df = balanced_df.randomSplit([0.7, 0.3], seed=42)
    logger.info(f"   Train: {train_df.count():,} | Test: {test_df.count():,}")
    
    logger.info(f"\n🎓 Entraînement RandomForest...")
    rf = RandomForestClassifier(
        featuresCol='features',
        labelCol='label',
        numTrees=100,
        maxDepth=10,
        seed=42
    )
    
    pipeline = Pipeline(stages=[rf])
    model = pipeline.fit(train_df)
    logger.info(f"✅ Modèle entraîné")
    
    logger.info(f"\n📊 Évaluation...")
    predictions = model.transform(test_df)
    
    auc = BinaryClassificationEvaluator(
        labelCol='label',
        metricName='areaUnderROC'
    ).evaluate(predictions)
    
    f1 = MulticlassClassificationEvaluator(
        labelCol='label',
        predictionCol='prediction',
        metricName='f1'
    ).evaluate(predictions)
    
    logger.info(f"\n{'='*60}")
    logger.info(f"📊 MÉTRIQUES")
    logger.info(f"{'='*60}")
    logger.info(f"🎯 AUC-ROC: {auc:.4f}")
    logger.info(f"🎯 F1-Score: {f1:.4f}")
    logger.info(f"{'='*60}")
    
    metrics_file = PROJECT_ROOT / "data" / "models" / "spark_model_metrics.json"
    metrics_file.parent.mkdir(parents=True, exist_ok=True)
    
    metrics = {
        'auc': float(auc),
        'f1': float(f1),
        'training_date': datetime.now().isoformat(),
        'model_type': 'Spark_RandomForestClassifier',
        'num_trees': 100,
        'model_in_memory': True
    }
    
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    
    logger.info(f"\n✅ Métriques sauvegardées: {metrics_file}")
    logger.info(f"💡 Modèle en mémoire Spark (pas sauvegardé sur disque)")
    
    return model


# ==========================================
# PARTIE 2 : STREAMING
# ==========================================

def create_features_streaming(df):
    """Créer les 23 features pour le streaming"""
    df = df.withColumn("hour", (col("step") % 24).cast(IntegerType()))
    df = df.withColumn("day", (col("step") / 24).cast(IntegerType()))
    df = df.withColumn("is_night", when((col("hour") >= 22) | (col("hour") <= 6), 1).otherwise(0))
    df = df.withColumn("is_weekend", when(col("day") % 7 >= 5, 1).otherwise(0))
    
    df = df.withColumn("amount_to_balance_orig", 
                      when(col("oldbalanceOrg") > 0, 
                           col("amount") / col("oldbalanceOrg")).otherwise(0))
    
    df = df.withColumn("balance_diff_orig", 
                      spark_abs(col("oldbalanceOrg") - col("newbalanceOrig") - col("amount")))
    
    df = df.withColumn("balance_diff_dest", 
                      spark_abs(col("oldbalanceDest") + col("amount") - col("newbalanceDest")))
    
    df = df.withColumn("has_balance_error", 
                      when((col("balance_diff_orig") > 0.01) | (col("balance_diff_dest") > 0.01), 1).otherwise(0))
    
    df = df.withColumn("is_amount_anomaly", when(col("amount") > 200000, 1).otherwise(0))
    df = df.withColumn("amount_to_max_ratio", col("amount") / lit(10000000))
    df = df.withColumn("tx_count_24h", lit(1))
    df = df.withColumn("amount_to_avg_ratio", col("amount") / lit(179862))
    
    df = df.withColumn("type_index", 
                      when(col("type") == "PAYMENT", 0)
                      .when(col("type") == "TRANSFER", 1)
                      .when(col("type") == "CASH_OUT", 2)
                      .when(col("type") == "DEBIT", 3)
                      .when(col("type") == "CASH_IN", 4)
                      .otherwise(0))
    
    df = df.withColumn("is_payment", when(col("type") == "PAYMENT", 1).otherwise(0))
    df = df.withColumn("is_transfer", when(col("type") == "TRANSFER", 1).otherwise(0))
    df = df.withColumn("is_cash_out", when(col("type") == "CASH_OUT", 1).otherwise(0))
    df = df.withColumn("is_debit", when(col("type") == "DEBIT", 1).otherwise(0))
    df = df.withColumn("is_cash_in", when(col("type") == "CASH_IN", 1).otherwise(0))
    
    return df


# Variable globale pour compter les batches
batch_counter = 0
fraud_counter = 0

def process_batch(batch_df, batch_id):
    """Traiter chaque micro-batch (foreachBatch)"""
    global batch_counter, fraud_counter
    
    if batch_df.isEmpty():
        return
    
    batch_counter += 1
    count = batch_df.count()
    fraud_counter += count
    
    logger.info(f"\n{'='*70}")
    logger.info(f"🚨 BATCH #{batch_counter} - {count} FRAUDE(S) DÉTECTÉE(S)")
    logger.info(f"{'='*70}")
    
    # Afficher les fraudes
    batch_df.select(
        "detection_time",
        "type", 
        "amount",
        "nameOrig",
        "nameDest",
        "prediction",
        "isFraud"
    ).show(truncate=False)
    
    logger.info(f"📊 Total fraudes détectées jusqu'à présent: {fraud_counter}")


def start_fraud_detection_streaming(spark, model):
    """Lancer la détection en temps réel avec le modèle en mémoire"""
    logger.info("\n" + "="*60)
    logger.info("🚀 PARTIE 2 : DÉTECTION EN TEMPS RÉEL")
    logger.info("="*60)
    
    schema = StructType([
        StructField("step", IntegerType()),
        StructField("type", StringType()),
        StructField("amount", DoubleType()),
        StructField("nameOrig", StringType()),
        StructField("oldbalanceOrg", DoubleType()),
        StructField("newbalanceOrig", DoubleType()),
        StructField("nameDest", StringType()),
        StructField("oldbalanceDest", DoubleType()),
        StructField("newbalanceDest", DoubleType()),
        StructField("isFraud", IntegerType()),
        StructField("isFlaggedFraud", IntegerType())
    ])
    
    logger.info(f"\n📡 Connexion à Kafka...")
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .load()
    
    logger.info(f"✅ Connecté au topic 'transactions'")
    
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("data.*", "kafka_timestamp")
    
    logger.info(f"🔧 Pipeline de features activé")
    features_df = create_features_streaming(parsed_df)
    
    feature_cols = [
        "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
        "hour", "day", "is_night", "is_weekend",
        "amount_to_balance_orig", "balance_diff_orig", "balance_diff_dest",
        "has_balance_error", "is_amount_anomaly", "amount_to_max_ratio",
        "tx_count_24h", "amount_to_avg_ratio",
        "type_index", "is_payment", "is_transfer", "is_cash_out", "is_debit", "is_cash_in"
    ]
    
    from pyspark.sql.functions import array
    features_df = features_df.withColumn(
        "features_array",
        array(*[col(c).cast(DoubleType()) for c in feature_cols])
    )
    
    features_df = features_df.withColumn(
        "features",
        array_to_vector(col("features_array"))
    )
    
    logger.info(f"🤖 Modèle RandomForest activé (en mémoire)")
    predictions_df = model.transform(features_df)
    
    predictions_df = predictions_df.withColumn("detection_time", current_timestamp())
    
    frauds_df = predictions_df.filter(col("prediction") == 1.0)
    
    output_df = frauds_df.select(
        "detection_time",
        "type",
        "amount",
        "nameOrig",
        "nameDest",
        "prediction",
        "isFraud"
    )
    
    logger.info(f"\n🎯 Démarrage de la détection...")
    logger.info(f"   Modèle: Spark RandomForest (100 arbres)")
    logger.info(f"   Output: Fraudes uniquement")
    logger.info(f"   Mode: foreachBatch (sans checkpoint)")
    logger.info(f"{'='*60}\n")
    
    # ✅ SOLUTION: foreachBatch au lieu de console
    # Pas besoin de checkpoint!
    query = output_df.writeStream \
        .foreachBatch(process_batch) \
        .start()
    
    logger.info(f"✅ Streaming démarré")
    logger.info(f"⏳ En attente de transactions Kafka...")
    logger.info(f"   (Ctrl+C pour arrêter)\n")
    
    return query


# ==========================================
# MAIN
# ==========================================

def main():
    """Fonction principale : Entraînement puis Streaming"""
    
    logger.info("\n" + "="*60)
    logger.info("🎯 DÉTECTION DE FRAUDES - SPARK MLLIB V2")
    logger.info("   Solution : foreachBatch (SANS checkpoint)")
    logger.info("="*60)
    
    spark = SparkSession.builder \
        .appName("FraudDetection-Complete-V2") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse") \
        .config("spark.local.dir", "C:/tmp/spark-temp") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    query = None
    
    try:
        model = train_fraud_model(spark)
        
        logger.info(f"\n⏸️  Appuyez sur Entrée pour démarrer le streaming...")
        input()
        
        query = start_fraud_detection_streaming(spark, model)
        
        query.awaitTermination()
        
    except KeyboardInterrupt:
        logger.info(f"\n⚠️  Interruption utilisateur (Ctrl+C)")
        logger.info(f"📊 Total fraudes détectées: {fraud_counter}")
    except Exception as e:
        logger.error(f"\n❌ Erreur: {e}")
        import traceback
        traceback.print_exc()
    finally:
        if query:
            query.stop()
        spark.stop()
        logger.info(f"\n✅ Session terminée")


if __name__ == "__main__":
    main()
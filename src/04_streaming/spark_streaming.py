"""
04_streaming/spark_streaming.py
================================
Spark Streaming Consumer - Détection de fraudes en temps réel
"""

import yaml
import json
import sqlite3
from pathlib import Path
from datetime import datetime
from loguru import logger

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, udf, when, current_timestamp,
    hour as spark_hour, dayofmonth, lit, count, avg, window
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType
)
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler

# Configuration
PROJECT_ROOT = Path(__file__).parent.parent.parent
CONFIG_FILE = PROJECT_ROOT / "config" / "config.yaml"

with open(CONFIG_FILE) as f:
    config = yaml.safe_load(f)


class FraudDetectionStreaming:
    """
    Système de détection de fraudes en temps réel avec Spark Streaming
    """
    
    def __init__(self):
        self.db_path = PROJECT_ROOT / config['paths']['database']
        self.model_path = PROJECT_ROOT / config['paths']['model_path']
        self.threshold = config['model']['threshold']
        
        # Créer la session Spark
        self.spark = self.create_spark_session()
        
        # Charger le modèle
        self.model = self.load_model()
        
        # Initialiser la base de données
        self.init_database()
        
        logger.info("✅ Système de détection initialisé")
    
    def create_spark_session(self):
        """
        Crée une session Spark avec support Kafka
        """
        logger.info("🔧 Création de la session Spark...")
        
        spark = SparkSession.builder \
            .appName("FraudDetectionStreaming") \
            .master(config['spark']['master']) \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
            .config("spark.sql.shuffle.partitions", "4") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        
        logger.info("✅ Session Spark créée")
        return spark
    
    def load_model(self):
        """
        Charge le modèle ML entraîné
        """
        logger.info(f"📦 Chargement du modèle: {self.model_path}")
        
        try:
            model = PipelineModel.load(str(self.model_path))
            logger.info("✅ Modèle chargé")
            return model
        
        except Exception as e:
            logger.error(f"❌ Erreur lors du chargement du modèle: {e}")
            logger.error("Assurez-vous d'avoir exécuté 03_train_model.py d'abord")
            raise
    
    def init_database(self):
        """
        Initialise la base de données SQLite
        """
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Table des transactions
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id TEXT UNIQUE NOT NULL,
                timestamp DATETIME,
                type TEXT,
                amount REAL,
                nameOrig TEXT,
                nameDest TEXT,
                is_fraud_actual INTEGER,
                is_processed INTEGER DEFAULT 0
            )
        """)
        
        # Table des prédictions
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fraud_predictions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id TEXT NOT NULL,
                fraud_probability REAL,
                is_fraud_predicted INTEGER,
                prediction_timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id)
            )
        """)
        
        # Table des alertes
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id TEXT NOT NULL,
                alert_type TEXT,
                severity TEXT,
                description TEXT,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                is_resolved INTEGER DEFAULT 0,
                FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id)
            )
        """)
        
        conn.commit()
        conn.close()
        
        logger.info(f"✅ Base de données initialisée: {self.db_path}")
    
    def get_transaction_schema(self):
        """
        Définit le schéma des transactions Kafka
        """
        return StructType([
            StructField("transaction_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("step", IntegerType(), False),
            StructField("type", StringType(), False),
            StructField("amount", DoubleType(), False),
            StructField("nameOrig", StringType(), False),
            StructField("oldbalanceOrg", DoubleType(), False),
            StructField("newbalanceOrig", DoubleType(), False),
            StructField("nameDest", StringType(), False),
            StructField("oldbalanceDest", DoubleType(), False),
            StructField("newbalanceDest", DoubleType(), False),
            StructField("isFraud", IntegerType(), False),
            StructField("isFlaggedFraud", IntegerType(), False)
        ])
    
    def read_kafka_stream(self):
        """
        Lit le flux Kafka
        """
        kafka_servers = config['kafka']['bootstrap_servers']
        topic = config['kafka']['topics']['transactions']
        
        logger.info(f"📡 Connexion au flux Kafka: {kafka_servers}/{topic}")
        
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parser le JSON
        schema = self.get_transaction_schema()
        
        df = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        logger.info("✅ Flux Kafka connecté")
        
        return df
    
    def engineer_features(self, df):
        """
        Crée les features en temps réel (version simplifiée)
        """
        # Features temporelles
        df = df.withColumn("hour", spark_hour(col("timestamp")))
        df = df.withColumn("day", dayofmonth(col("timestamp")))
        df = df.withColumn("is_night", when((col("hour") >= 22) | (col("hour") <= 6), 1).otherwise(0))
        df = df.withColumn("is_weekend", lit(0))  # Simplifié
        
        # Features de vélocité (simplifiées)
        df = df.withColumn("tx_count_1h", lit(1))
        df = df.withColumn("tx_count_24h", lit(1))
        df = df.withColumn("amount_to_avg_ratio", lit(1.0))
        
        # Features de balance
        df = df.withColumn(
            "amount_to_balance_orig",
            when(col("oldbalanceOrg") > 0, col("amount") / col("oldbalanceOrg")).otherwise(0)
        )
        df = df.withColumn("balance_diff_orig", col("oldbalanceOrg") - col("newbalanceOrig"))
        df = df.withColumn("balance_diff_dest", col("newbalanceDest") - col("oldbalanceDest"))
        df = df.withColumn("has_balance_error", lit(0))
        df = df.withColumn("is_amount_anomaly", when(col("amount") > 50000, 1).otherwise(0))
        
        # Type encoding (simplifié)
        df = df.withColumn("type_index", 
            when(col("type") == "PAYMENT", 0)
            .when(col("type") == "TRANSFER", 1)
            .when(col("type") == "CASH_OUT", 2)
            .when(col("type") == "DEBIT", 3)
            .when(col("type") == "CASH_IN", 4)
            .otherwise(0)
        )
        
        # One-hot encoding
        df = df.withColumn("is_payment", when(col("type") == "PAYMENT", 1).otherwise(0))
        df = df.withColumn("is_transfer", when(col("type") == "TRANSFER", 1).otherwise(0))
        df = df.withColumn("is_cash_out", when(col("type") == "CASH_OUT", 1).otherwise(0))
        df = df.withColumn("is_debit", when(col("type") == "DEBIT", 1).otherwise(0))
        df = df.withColumn("is_cash_in", when(col("type") == "CASH_IN", 1).otherwise(0))
        
        return df
    
    def apply_model(self, df):
        """
        Applique le modèle ML pour prédire les fraudes
        """
        # Préparer les features
        feature_cols = [
            'amount', 'oldbalanceOrg', 'newbalanceOrig',
            'oldbalanceDest', 'newbalanceDest',
            'hour', 'day', 'is_night', 'is_weekend',
            'tx_count_1h', 'tx_count_24h',
            'amount_to_avg_ratio', 'amount_to_balance_orig',
            'balance_diff_orig', 'balance_diff_dest',
            'has_balance_error', 'is_amount_anomaly',
            'type_index',
            'is_payment', 'is_transfer', 'is_cash_out', 'is_debit', 'is_cash_in'
        ]
        
        # Assembler les features
        assembler = VectorAssembler(inputCols=feature_cols, outputCol='features', handleInvalid='keep')
        df = assembler.transform(df)
        
        # Appliquer le modèle
        predictions = self.model.transform(df)
        
        # Extraire la probabilité de fraude
        get_prob = udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())
        predictions = predictions.withColumn('fraud_probability', get_prob(col('probability')))
        
        # Décision finale
        predictions = predictions.withColumn(
            'is_fraud_predicted',
            when(col('fraud_probability') >= self.threshold, 1).otherwise(0)
        )
        
        return predictions
    
    def save_to_database(self, batch_df, batch_id):
        """
        Sauvegarde les résultats dans SQLite
        """
        try:
            # Convertir en Pandas
            pandas_df = batch_df.select(
                'transaction_id', 'timestamp', 'type', 'amount',
                'nameOrig', 'nameDest', 'isFraud',
                'fraud_probability', 'is_fraud_predicted'
            ).toPandas()
            
            if len(pandas_df) == 0:
                return
            
            # Sauvegarder dans SQLite
            conn = sqlite3.connect(self.db_path)
            
            for _, row in pandas_df.iterrows():
                # Transaction
                conn.execute("""
                    INSERT OR IGNORE INTO transactions 
                    (transaction_id, timestamp, type, amount, nameOrig, nameDest, is_fraud_actual)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    row['transaction_id'], row['timestamp'], row['type'],
                    row['amount'], row['nameOrig'], row['nameDest'], row['isFraud']
                ))
                
                # Prédiction
                conn.execute("""
                    INSERT INTO fraud_predictions 
                    (transaction_id, fraud_probability, is_fraud_predicted)
                    VALUES (?, ?, ?)
                """, (
                    row['transaction_id'], row['fraud_probability'], row['is_fraud_predicted']
                ))
                
                # Alerte si fraude détectée
                if row['is_fraud_predicted'] == 1:
                    severity = "HIGH" if row['fraud_probability'] > 0.9 else "MEDIUM"
                    conn.execute("""
                        INSERT INTO alerts 
                        (transaction_id, alert_type, severity, description)
                        VALUES (?, ?, ?, ?)
                    """, (
                        row['transaction_id'], 
                        "FRAUD_DETECTED",
                        severity,
                        f"Probabilité de fraude: {row['fraud_probability']:.2%}"
                    ))
            
            conn.commit()
            conn.close()
            
            # Log
            frauds_detected = len(pandas_df[pandas_df['is_fraud_predicted'] == 1])
            logger.info(f"💾 Batch {batch_id}: {len(pandas_df)} transactions | 🚨 {frauds_detected} fraudes détectées")
            
        except Exception as e:
            logger.error(f"❌ Erreur sauvegarde: {e}")
    
    def start_streaming(self):
        """
        Démarre le streaming
        """
        logger.info("=" * 60)
        logger.info("🚀 DÉMARRAGE DE LA DÉTECTION EN TEMPS RÉEL")
        logger.info("=" * 60)
        
        # Lire le flux
        stream_df = self.read_kafka_stream()
        
        # Feature engineering
        stream_df = self.engineer_features(stream_df)
        
        # Appliquer le modèle
        predictions = self.apply_model(stream_df)
        
        # Écrire dans la base de données
        query = predictions.writeStream \
            .foreachBatch(self.save_to_database) \
            .outputMode("append") \
            .trigger(processingTime=f"{config['spark']['streaming']['batch_interval']} seconds") \
            .start()
        
        logger.info("✅ Détection en cours...")
        logger.info("   Appuyez sur Ctrl+C pour arrêter")
        
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("\n⚠️  Arrêt demandé")
            query.stop()
            self.spark.stop()


def main():
    """
    Point d'entrée
    """
    detector = FraudDetectionStreaming()
    detector.start_streaming()


if __name__ == "__main__":
    main()
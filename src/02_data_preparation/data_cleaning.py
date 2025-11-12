"""
data_cleaning.py
================
Nettoyage et feature engineering avec Apache Spark
Version modifiée compatible Windows (sans problème winutils.exe)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, count, avg, sum as spark_sum, abs as spark_abs,
    lit, stddev, lag, row_number
)
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, DoubleType
from pyspark.ml.feature import VectorAssembler, StandardScaler, StringIndexer
from pathlib import Path
from loguru import logger
import sys

# Configuration des logs
logger.remove()
logger.add(sys.stdout, format="<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>")

# Chemins
PROJECT_ROOT = Path(__file__).parent.parent.parent
RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw" / "transactions.csv"
PROCESSED_DATA_PATH = PROJECT_ROOT / "data" / "processed"


# ==========================================
# SESSION SPARK
# ==========================================

def create_spark_session():
    """Créer une session Spark optimisée"""
    logger.info("🚀 Création de la session Spark...")
    
    spark = SparkSession.builder \
        .appName("FraudDetection-DataCleaning") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.default.parallelism", "8") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info(f"✅ Spark {spark.version} démarré")
    return spark


# ==========================================
# CHARGEMENT DES DONNÉES
# ==========================================

def load_data(spark):
    """Charger les données brutes"""
    logger.info(f"📂 Chargement depuis: {RAW_DATA_PATH}")
    
    df = spark.read.csv(
        str(RAW_DATA_PATH),
        header=True,
        inferSchema=True
    )
    
    count = df.count()
    logger.info(f"✅ {count:,} transactions chargées")
    logger.info(f"   Colonnes: {df.columns}")
    
    return df


# ==========================================
# NETTOYAGE
# ==========================================

def clean_data(df):
    """Nettoyage des données"""
    logger.info("🧹 Nettoyage des données...")
    
    initial_count = df.count()
    
    # Supprimer nulls
    df = df.dropna(subset=['amount', 'type', 'nameOrig', 'nameDest'])
    
    # Montants valides
    df = df.filter(col('amount') > 0)
    
    # Types valides
    valid_types = ['PAYMENT', 'TRANSFER', 'CASH_OUT', 'DEBIT', 'CASH_IN']
    df = df.filter(col('type').isin(valid_types))
    
    final_count = df.count()
    removed = initial_count - final_count
    
    logger.info(f"✅ {final_count:,} transactions après nettoyage")
    logger.info(f"   Supprimées: {removed:,} ({removed/initial_count*100:.2f}%)")
    
    return df


# ==========================================
# FEATURE ENGINEERING
# ==========================================

def create_temporal_features(df):
    """Features temporelles"""
    logger.info("  ⏰ Features temporelles...")
    
    df = df.withColumn('hour', col('step') % 24)
    df = df.withColumn('day', (col('step') / 24).cast(IntegerType()) + 1)
    df = df.withColumn('is_night', 
        when((col('hour') >= 22) | (col('hour') <= 6), 1).otherwise(0))
    df = df.withColumn('is_weekend',
        when((col('day') % 7 == 6) | (col('day') % 7 == 0), 1).otherwise(0))
    
    return df


def create_balance_features(df):
    """Features de balance"""
    logger.info("  💰 Features de balance...")
    
    # Ratios
    df = df.withColumn('amount_to_balance_orig',
        when(col('oldbalanceOrg') > 0, col('amount') / col('oldbalanceOrg')).otherwise(0))
    
    # Différences
    df = df.withColumn('balance_diff_orig', col('oldbalanceOrg') - col('newbalanceOrig'))
    df = df.withColumn('balance_diff_dest', col('newbalanceDest') - col('oldbalanceDest'))
    
    # Erreurs
    df = df.withColumn('balance_error_orig',
        spark_abs(col('oldbalanceOrg') - col('newbalanceOrig') - col('amount')))
    df = df.withColumn('balance_error_dest',
        spark_abs(col('oldbalanceDest') - col('newbalanceDest') + col('amount')))
    
    df = df.withColumn('has_balance_error',
        when((col('balance_error_orig') > 0.01) | (col('balance_error_dest') > 0.01), 1).otherwise(0))
    
    return df


def create_categorical_features(df):
    """Features catégorielles"""
    logger.info("  🏷️  Features catégorielles...")
    
    # Encoder type
    indexer = StringIndexer(inputCol='type', outputCol='type_index')
    df = indexer.fit(df).transform(df)
    
    # One-hot manuel
    df = df.withColumn('is_payment', when(col('type') == 'PAYMENT', 1).otherwise(0))
    df = df.withColumn('is_transfer', when(col('type') == 'TRANSFER', 1).otherwise(0))
    df = df.withColumn('is_cash_out', when(col('type') == 'CASH_OUT', 1).otherwise(0))
    df = df.withColumn('is_debit', when(col('type') == 'DEBIT', 1).otherwise(0))
    df = df.withColumn('is_cash_in', when(col('type') == 'CASH_IN', 1).otherwise(0))
    
    return df


def create_statistical_features(df):
    """Features statistiques"""
    logger.info("  📊 Features statistiques...")
    
    # Window par client
    window_client = Window.partitionBy('nameOrig')
    
    # Stats
    df = df.withColumn('client_avg_amount', avg('amount').over(window_client))
    df = df.withColumn('client_tx_count', count('*').over(window_client))
    df = df.withColumn('client_max_amount', spark_sum('amount').over(window_client))
    
    # Anomalies
    df = df.withColumn('is_amount_anomaly',
        when(col('amount') > col('client_avg_amount') * 3, 1).otherwise(0))
    
    df = df.withColumn('amount_to_max_ratio',
        when(col('client_max_amount') > 0, col('amount') / col('client_max_amount')).otherwise(0))
    
    return df


def create_velocity_features(df):
    """Features de vélocité"""
    logger.info("  🚀 Features de vélocité...")
    
    # Trier par client et temps
    df = df.orderBy('nameOrig', 'step')
    
    # Window temporel
    window_24h = Window.partitionBy('nameOrig').orderBy('step').rangeBetween(-24, 0)
    
    # Compteurs
    df = df.withColumn('tx_count_24h', count('*').over(window_24h))
    df = df.withColumn('avg_amount_24h', avg('amount').over(window_24h))
    
    # Ratio
    df = df.withColumn('amount_to_avg_ratio',
        when(col('avg_amount_24h') > 0, col('amount') / col('avg_amount_24h')).otherwise(1.0))
    
    return df


def engineer_features(df):
    """Pipeline complet de feature engineering"""
    logger.info("🔧 Feature Engineering...")
    
    df = create_temporal_features(df)
    df = create_balance_features(df)
    df = create_categorical_features(df)
    df = create_statistical_features(df)
    df = create_velocity_features(df)
    
    logger.info("✅ Features créées")
    
    return df


# ==========================================
# PRÉPARATION ML
# ==========================================

def prepare_ml_features(df):
    """Préparer les features pour ML"""
    logger.info("🤖 Préparation ML...")
    
    # Liste des features
    feature_cols = [
        # Montants
        'amount', 'oldbalanceOrg', 'newbalanceOrig',
        'oldbalanceDest', 'newbalanceDest',
        
        # Temporelles
        'hour', 'day', 'is_night', 'is_weekend',
        
        # Balance
        'amount_to_balance_orig', 'balance_diff_orig', 'balance_diff_dest',
        'has_balance_error',
        
        # Statistiques
        'is_amount_anomaly', 'amount_to_max_ratio',
        
        # Vélocité
        'tx_count_24h', 'amount_to_avg_ratio',
        
        # Catégorielles
        'type_index', 'is_payment', 'is_transfer',
        'is_cash_out', 'is_debit', 'is_cash_in'
    ]
    
    # Remplacer NaN/Inf
    logger.info("  Nettoyage valeurs...")
    for col_name in feature_cols:
        df = df.withColumn(col_name,
            when(col(col_name).isNull(), 0).otherwise(col(col_name)))
        df = df.withColumn(col_name,
            when((col(col_name) == float('inf')) | (col(col_name) == float('-inf')), 0)
            .otherwise(col(col_name)))
    
    # Assembler
    logger.info("  Assemblage features...")
    assembler = VectorAssembler(
        inputCols=feature_cols,
        outputCol='features_raw',
        handleInvalid='skip'
    )
    df = assembler.transform(df)
    
    # Normaliser
    logger.info("  Normalisation...")
    scaler = StandardScaler(
        inputCol='features_raw',
        outputCol='features',
        withStd=True,
        withMean=False
    )
    scaler_model = scaler.fit(df)
    df = scaler_model.transform(df)
    
    # Label
    df = df.withColumnRenamed('isFraud', 'label')
    
    logger.info("✅ Features ML préparées")
    logger.info(f"   Nombre de features: {len(feature_cols)}")
    
    return df, feature_cols


# ==========================================
# SAUVEGARDE (MODIFIÉ POUR WINDOWS)
# ==========================================

def save_processed_data(df):
    """
    Sauvegarde les données traitées
    Version modifiée pour Windows (évite problème winutils.exe)
    """
    import numpy as np
    
    output_path = PROCESSED_DATA_PATH / "transactions_clean.parquet"
    
    logger.info(f"💾 Sauvegarde des données traitées...")
    logger.info(f"   Destination: {output_path}")
    
    # Créer le dossier
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Sélectionner colonnes
    df_to_save = df.select('label', 'features')
    
    # ✅ SOLUTION WINDOWS: Convertir en Pandas puis sauvegarder
    logger.info("   Conversion en Pandas (évite winutils.exe)...")
    pandas_df = df_to_save.toPandas()
    
    # ✅ CONVERSION DES SPARSEVECTOR EN ARRAYS
    logger.info("   Conversion des vecteurs Spark en arrays...")
    pandas_df['features'] = pandas_df['features'].apply(
        lambda x: x.toArray() if hasattr(x, 'toArray') else np.array(x)
    )
    
    logger.info(f"   Sauvegarde Parquet...")
    pandas_df.to_parquet(str(output_path), index=False)
    
    logger.info(f"✅ Données sauvegardées: {output_path}")
    logger.info(f"   Lignes: {len(pandas_df):,}")
    logger.info(f"   Taille: {output_path.stat().st_size / (1024**2):.2f} MB")
    
    return output_path


# ==========================================
# STATISTIQUES
# ==========================================

def print_statistics(df, feature_cols):
    """Afficher les statistiques finales"""
    logger.info("\n" + "="*60)
    logger.info("📊 STATISTIQUES FINALES")
    logger.info("="*60)
    
    total = df.count()
    frauds = df.filter(col('label') == 1).count()
    normal = total - frauds
    
    logger.info(f"📋 Total transactions: {total:,}")
    logger.info(f"🚨 Fraudes: {frauds:,} ({frauds/total*100:.2f}%)")
    logger.info(f"✅ Normales: {normal:,} ({normal/total*100:.2f}%)")
    logger.info(f"🔢 Features créées: {len(feature_cols)}")
    
    logger.info(f"\n📝 Liste des features:")
    for i, feat in enumerate(feature_cols, 1):
        logger.info(f"  {i:2d}. {feat}")
    
    logger.info("\n" + "="*60)


# ==========================================
# MAIN
# ==========================================

def main():
    """Fonction principale"""
    try:
        logger.info("\n" + "="*60)
        logger.info("🚀 DÉMARRAGE DU NETTOYAGE ET FEATURE ENGINEERING")
        logger.info("="*60 + "\n")
        
        # 1. Créer Spark
        spark = create_spark_session()
        
        # 2. Charger
        df = load_data(spark)
        
        # 3. Nettoyer
        df = clean_data(df)
        
        # 4. Feature Engineering
        df = engineer_features(df)
        
        # 5. Préparer ML
        df, feature_cols = prepare_ml_features(df)
        
        # 6. Statistiques
        print_statistics(df, feature_cols)
        
        # 7. Sauvegarder
        output_path = save_processed_data(df)
        
        logger.info("\n" + "="*60)
        logger.info("✅ TRAITEMENT TERMINÉ AVEC SUCCÈS")
        logger.info("="*60)
        logger.info(f"📁 Fichier créé: {output_path}")
        logger.info(f"🎯 Prêt pour l'entraînement du modèle!")
        logger.info("="*60 + "\n")
        
        # Arrêter Spark
        spark.stop()
        
    except Exception as e:
        logger.error(f"❌ Erreur: {e}")
        raise


if __name__ == "__main__":
    main()
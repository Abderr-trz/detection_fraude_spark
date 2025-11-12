"""
test_spark_winutils.py
======================
Script de test pour vérifier que Spark fonctionne avec winutils.exe
"""

from pyspark.sql import SparkSession

print("="*70)
print("🧪 TEST SPARK + winutils.exe")
print("="*70)

try:
    print("\n1️⃣ Création de la session Spark...")
    
    spark = SparkSession.builder \
        .appName("Test-Winutils") \
        .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse") \
        .config("spark.local.dir", "C:/tmp/spark-temp") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print("✅ Session Spark créée")
    
    # Test 2: Créer un DataFrame
    print("\n2️⃣ Test création DataFrame...")
    df = spark.createDataFrame([
        (1, "Alice", 29),
        (2, "Bob", 31),
        (3, "Charlie", 25)
    ], ["id", "name", "age"])
    
    print("✅ DataFrame créé")
    
    # Test 3: Afficher
    print("\n3️⃣ Test affichage...")
    df.show()
    print("✅ Affichage OK")
    
    # Test 4: Écrire un fichier (test critique pour winutils)
    print("\n4️⃣ Test écriture fichier Parquet...")
    output_path = "C:/tmp/spark-test/test_output.parquet"
    df.write.mode("overwrite").parquet(output_path)
    print(f"✅ Fichier écrit: {output_path}")
    
    # Test 5: Relire
    print("\n5️⃣ Test lecture fichier Parquet...")
    df_read = spark.read.parquet(output_path)
    df_read.show()
    print("✅ Fichier relu")
    
    # Test 6: Test Streaming (le plus critique)
    print("\n6️⃣ Test Spark Streaming...")
    from pyspark.sql.functions import col
    
    # Créer un stream rate source (génère des données)
    streaming_df = spark.readStream \
        .format("rate") \
        .option("rowsPerSecond", 1) \
        .load()
    
    print("✅ Stream créé")
    
    # Essayer d'écrire (avec checkpoint)
    print("\n7️⃣ Test writeStream avec checkpoint...")
    
    query = streaming_df.writeStream \
        .format("memory") \
        .queryName("test_table") \
        .option("checkpointLocation", "C:/tmp/spark-checkpoint/test") \
        .start()
    
    print("✅ Streaming démarré")
    
    # Attendre un peu
    import time
    time.sleep(3)
    
    # Arrêter
    query.stop()
    print("✅ Streaming arrêté")
    
    # Arrêter Spark
    spark.stop()
    
    print("\n" + "="*70)
    print("🎉 TOUS LES TESTS RÉUSSIS!")
    print("="*70)
    print("✅ winutils.exe fonctionne correctement")
    print("✅ Spark peut écrire des fichiers")
    print("✅ Spark Streaming peut utiliser des checkpoints")
    print("✅ Vous pouvez maintenant utiliser Spark Streaming!")
    print("="*70)
    
except Exception as e:
    print(f"\n❌ ERREUR: {e}")
    print("\nSi vous voyez 'ExitCodeException exitCode=-1073741515':")
    print("→ winutils.exe n'est pas correctement configuré")
    print("→ Vérifiez les étapes 1-5 du guide")
    import traceback
    traceback.print_exc()
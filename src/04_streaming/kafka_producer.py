"""
04_streaming/kafka_producer.py
===============================
Kafka Producer - Simule l'envoi de transactions en temps réel
"""

import json
import time
import random
import yaml
from pathlib import Path
from datetime import datetime
from kafka import KafkaProducer
from loguru import logger
import pandas as pd

# Configuration
PROJECT_ROOT = Path(__file__).parent.parent.parent
CONFIG_FILE = PROJECT_ROOT / "config" / "config.yaml"

with open(CONFIG_FILE) as f:
    config = yaml.safe_load(f)


class TransactionProducer:
    """
    Producteur Kafka qui simule l'envoi de transactions
    """
    
    def __init__(self):
        self.bootstrap_servers = config['kafka']['bootstrap_servers']
        self.topic = config['kafka']['topics']['transactions']
        self.transactions_per_second = config['simulation']['transactions_per_second']
        
        # Charger les données pour simulation
        self.load_sample_data()
        
        # Créer le producer
        self.producer = self.create_producer()
        
        logger.info(f"✅ Producer Kafka initialisé")
        logger.info(f"   Topic: {self.topic}")
        logger.info(f"   Débit: {self.transactions_per_second} tx/sec")
    
    def load_sample_data(self):
        """
        Charge un échantillon de données pour simulation
        """
        data_path = PROJECT_ROOT / "data" / "raw" / "PS_20174392719_1491204439457_log.csv"
        
        logger.info(f"📂 Chargement des données: {data_path}")
        
        # Charger un échantillon
        self.df = pd.read_csv(data_path, nrows=10000)
        
        # Mélanger
        self.df = self.df.sample(frac=1).reset_index(drop=True)
        
        logger.info(f"✅ {len(self.df):,} transactions chargées")
    
    def create_producer(self):
        """
        Crée le producer Kafka
        """
        try:
            producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            return producer
        
        except Exception as e:
            logger.error(f"❌ Erreur lors de la création du producer: {e}")
            logger.info("""
            🔧 Assurez-vous que Kafka est démarré:
            
            1. Démarrer Zookeeper:
               bin/zookeeper-server-start.sh config/zookeeper.properties
            
            2. Démarrer Kafka:
               bin/kafka-server-start.sh config/server.properties
            
            3. Créer le topic:
               bin/kafka-topics.sh --create --topic transactions --bootstrap-server localhost:9092
            """)
            raise
    
    def create_transaction_message(self, row):
        """
        Crée un message de transaction à partir d'une ligne du dataset
        """
        transaction = {
            'transaction_id': f"TX_{datetime.now().strftime('%Y%m%d%H%M%S')}_{random.randint(1000, 9999)}",
            'timestamp': datetime.now().isoformat(),
            'step': int(row['step']),
            'type': row['type'],
            'amount': float(row['amount']),
            'nameOrig': row['nameOrig'],
            'oldbalanceOrg': float(row['oldbalanceOrg']),
            'newbalanceOrig': float(row['newbalanceOrig']),
            'nameDest': row['nameDest'],
            'oldbalanceDest': float(row['oldbalanceDest']),
            'newbalanceDest': float(row['newbalanceDest']),
            'isFraud': int(row['isFraud']),
            'isFlaggedFraud': int(row['isFlaggedFraud'])
        }
        
        return transaction
    
    def send_transaction(self, transaction):
        """
        Envoie une transaction vers Kafka
        """
        try:
            future = self.producer.send(self.topic, value=transaction)
            future.get(timeout=10)  # Attendre la confirmation
            
            # Log coloré selon le type
            fraud_indicator = "🚨 FRAUDE" if transaction['isFraud'] == 1 else "✅ Normale"
            logger.info(f"📤 {fraud_indicator} | {transaction['transaction_id']} | "
                       f"{transaction['type']} | {transaction['amount']:.2f} MAD")
            
            return True
        
        except Exception as e:
            logger.error(f"❌ Erreur d'envoi: {e}")
            return False
    
    def start_streaming(self, duration_minutes=None):
        """
        Démarre le streaming de transactions
        """
        logger.info("=" * 60)
        logger.info("🚀 DÉMARRAGE DU STREAMING DE TRANSACTIONS")
        logger.info("=" * 60)
        
        if duration_minutes:
            logger.info(f"⏱️  Durée: {duration_minutes} minutes")
        else:
            logger.info("⏱️  Durée: Infinie (Ctrl+C pour arrêter)")
        
        start_time = time.time()
        transaction_count = 0
        fraud_count = 0
        
        try:
            index = 0
            
            while True:
                # Vérifier la durée
                if duration_minutes:
                    elapsed_minutes = (time.time() - start_time) / 60
                    if elapsed_minutes >= duration_minutes:
                        break
                
                # Récupérer la transaction
                row = self.df.iloc[index % len(self.df)]
                
                # Créer et envoyer
                transaction = self.create_transaction_message(row)
                
                if self.send_transaction(transaction):
                    transaction_count += 1
                    if transaction['isFraud'] == 1:
                        fraud_count += 1
                
                # Passer à la suivante
                index += 1
                
                # Respecter le débit
                time.sleep(1 / self.transactions_per_second)
        
        except KeyboardInterrupt:
            logger.info("\n⚠️  Arrêt demandé par l'utilisateur")
        
        finally:
            # Statistiques finales
            elapsed_time = time.time() - start_time
            
            logger.info("\n" + "=" * 60)
            logger.info("📊 STATISTIQUES DU STREAMING")
            logger.info("=" * 60)
            logger.info(f"⏱️  Durée: {elapsed_time:.2f} secondes")
            logger.info(f"📤 Transactions envoyées: {transaction_count:,}")
            logger.info(f"🚨 Fraudes: {fraud_count:,} ({fraud_count/max(transaction_count,1)*100:.2f}%)")
            logger.info(f"📈 Débit moyen: {transaction_count/elapsed_time:.2f} tx/sec")
            logger.info("=" * 60)
            
            # Fermer le producer
            self.producer.flush()
            self.producer.close()
            logger.info("✅ Producer fermé proprement")


def main():
    """
    Point d'entrée principal
    """
    producer = TransactionProducer()
    
    # Démarrer le streaming
    duration = config['simulation'].get('duration_minutes', 60)
    producer.start_streaming(duration_minutes=duration)


if __name__ == "__main__":
    main()
# Détection de Fraude avec Apache Spark

Projet de détection de fraude comprenant préparation de données, entraînement de modèle avec Spark MLlib, streaming Kafka/Spark, et un dashboard.

## Prérequis
- Python 3.11 (recommandé)
- Git installé et configuré (`git --version`)
- Java/JRE pour Spark
- Optionnel: Kafka local pour la partie streaming

## Installation
```bash
# Cloner (après création du repo GitHub)
# git clone https://github.com/<votre-utilisateur>/<votre-repo>.git

# Dans Windows PowerShell
cd C:\detect_fraude
python -m venv venv
./venv/Scripts/Activate.ps1
pip install -r config/requirements.txt
```

## Configuration
Paramétrer `config/config.yaml`. Les chemins par défaut pointent vers `C:\detect_fraude\data\...`.
- `paths.processed_data`: Parquet des transactions nettoyées
- `paths.model_path`: répertoire pour la sauvegarde du modèle
- `spark` : configs mémoire, partitions, master (`local[*]`)
- `preprocessing` : sampling, split, équilibrage
- `model` : algorithme et hyperparamètres, validation croisée

## Entraînement du Modèle
```bash
# Venv activé
python src/03_model_training/train_model.py
```
- Charge les données Parquet, convertit les features, équilibre, split, entraîne, évalue et sauvegarde.
- Métriques: `data/models/model_metrics.json`
- Modèle: `data/models/fraud_detection_model/`

## Streaming (Kafka + Spark)
- Producteur: `src/04_streaming/kafka_producer.py`
- Streaming: `src/04_streaming/spark_streaming.py`
- Nécessite Kafka lancé en local (voir `docker-compose.yml` ou installation locale).

## Dashboard
```bash
streamlit run src/06_dashboard/app.py
```

## Bonnes Pratiques Git
- Les données lourdes (Parquet, DB, modèles) sont exclues par `.gitignore`.
- Utiliser des branches pour fonctionnalités.
- Optionnel: Git LFS si besoin de versionner des gros fichiers.

## Pousser sur GitHub
1. Créez le dépôt sur GitHub (vide, sans README).
2. Dans le dossier du projet:
```bash
git init
git add .
git commit -m "Initial commit"
git branch -M main
git remote add origin https://github.com/<utilisateur>/<repo>.git
git push -u origin main
```

## Licence
Choisissez une licence (MIT, Apache-2.0, etc.) et ajoutez un fichier `LICENSE` si nécessaire.
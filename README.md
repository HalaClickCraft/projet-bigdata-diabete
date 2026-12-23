# Projet Big Data — Prédiction du diabète et suivi des maladies chroniques

Projet de groupe (5 membres) autour de l'écosystème **Hadoop / Spark / Hive / HBase**.

## Structure du projet

```text
projet-bigdata-diabete/
├── data/
│   ├── raw/                  # Données brutes (Membre 1)
│   └── clean/                # Données nettoyées Parquet/CSV (Membre 2)
├── docs/
│   └── DATA_DICTIONARY.md    # Dictionnaire complet des variables (Membre 1)
├── scripts/
│   ├── 01_ingestion/         # Scripts d'upload HDFS (Membre 1)
│   ├── 02_cleaning/          # PySpark nettoyage + stats (Membre 2)
│   ├── 03_hive/              # Requêtes HiveQL + graphes (Membre 3)
│   ├── 04_mllib/             # Spark MLlib modèles + scores (Membre 4)
│   └── 05_hbase/             # HBase dossier patient + éthique + démo (Membre 5)
├── docker-compose.yml        # Environnement HDFS + PySpark/Jupyter
├── hadoop.env                # Configuration Hadoop HDFS
└── README.md
```

## Démarrage rapide (Membre 1)

### 1. Lancer Docker Desktop
Ouvre **Docker Desktop** sur Windows et attends qu'il soit prêt (icône verte).

### 2. Démarrer le cluster Hadoop + PySpark
```powershell
cd C:\Users\ENVY\Downloads\projet-bigdata-diabete
docker compose up -d
```

Interfaces web disponibles :
- **HDFS NameNode UI** : http://localhost:9870
- **Jupyter Lab (PySpark)** : http://localhost:8888 (token : `bigdata`)
- **Spark UI** : http://localhost:4040

### 3. Charger les données dans HDFS
```powershell
.\scripts\01_ingestion\upload_to_hdfs.ps1
```

Vérifie ensuite dans le navigateur :
- http://localhost:9870/explorer.html#/diabete/raw

## Passation vers Membre 2 (Nettoyage & Statistiques)

Tout est prêt dans HDFS :
- `/diabete/raw/pima/pima_diabetes.csv`
- `/diabete/raw/brfss/diabetes_binary_health_indicators_BRFSS2015.csv`
- `/diabete/raw/brfss/diabetes_012_health_indicators_BRFSS2015.csv`
- `/diabete/raw/brfss/diabetes_binary_5050split_health_indicators_BRFSS2015.csv`
- `/diabete/raw/hospitals/diabetic_data.csv`
- `/diabete/raw/hospitals/IDS_mapping.csv`

Dossiers préparés pour la suite :
- `/diabete/clean/` → sauvegarder les datasets nettoyés ici
- `/diabete/output/` → résultats finaux (stats, scores ML)

Voir **[docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md)** pour la description de chaque colonne et la liste exacte des anomalies à nettoyer (`0` impossibles dans Pima, `?` et anonymisation dans Hospitals, doublons dans BRFSS).

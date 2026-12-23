#!/bin/bash
set -e

echo "=== Creation de l'arborescence HDFS ==="
hdfs dfs -mkdir -p /diabete/raw/pima
hdfs dfs -mkdir -p /diabete/raw/brfss
hdfs dfs -mkdir -p /diabete/raw/hospitals
hdfs dfs -mkdir -p /diabete/clean
hdfs dfs -mkdir -p /diabete/output

echo "=== Upload des donnees brutes dans HDFS ==="
hdfs dfs -put -f /data/raw/pima_diabetes.csv /diabete/raw/pima/
hdfs dfs -put -f /data/raw/diabetes_binary_health_indicators_BRFSS2015.csv /diabete/raw/brfss/
hdfs dfs -put -f /data/raw/diabetes_012_health_indicators_BRFSS2015.csv /diabete/raw/brfss/
hdfs dfs -put -f /data/raw/diabetes_binary_5050split_health_indicators_BRFSS2015.csv /diabete/raw/brfss/
hdfs dfs -put -f /data/raw/diabetic_data.csv /diabete/raw/hospitals/
hdfs dfs -put -f /data/raw/IDS_mapping.csv /diabete/raw/hospitals/

echo "=== Verification du contenu HDFS ==="
hdfs dfs -ls -h -R /diabete/raw
echo "=== Termine ! HDFS pret pour Membre 2 (Nettoyage) ==="

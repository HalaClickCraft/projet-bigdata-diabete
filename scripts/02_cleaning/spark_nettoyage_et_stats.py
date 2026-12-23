#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
Projet Big Data — Prédiction du diabète et suivi des maladies chroniques
Rôle : Membre 2 (Étapes 2 & 3 — Nettoyage, Anonymisation & Statistiques)
Technologie : Apache Spark (PySpark)
=============================================================================

Ce script réalise :
  - ÉTAPE 2 : Nettoyage des données (valeurs à 0 impossibles, valeurs manquantes,
              doublons) et anonymisation (identifiant patient haché SHA-256 + sel).
  - ÉTAPE 3 : Statistiques descriptives (résumé global, moyennes par classe,
              distributions par tranche d'âge et catégorie d'IMC).

Datasets pris en charge automatiquement :
  1. Pima Indians Diabetes Database (pima_diabetes.csv)
  2. CDC BRFSS Diabetes Health Indicators (diabetes_binary_health_indicators_BRFSS2015.csv)

Exemples d'exécution :
  - En local / Docker Jupyter (utilise ./data/raw par défaut) :
      spark-submit scripts/02_cleaning/spark_nettoyage_et_stats.py
  - Avec chemins personnalisés :
      spark-submit scripts/02_cleaning/spark_nettoyage_et_stats.py --input-dir ./data/raw --output-dir ./data/clean
  - Sur HDFS :
      spark-submit scripts/02_cleaning/spark_nettoyage_et_stats.py \
          --input-dir hdfs:///diabete/raw \
          --output-dir hdfs:///diabete/clean
"""

import argparse
import sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


# Sel utilisé pour l'anonymisation par hachage SHA-256 (à garder secret en production)
ANONYMIZATION_SALT = "DIABETES_BIGDATA_2026_SALT"


def create_spark_session(app_name: str = "Diabetes_Cleaning_And_Stats") -> SparkSession:
    """Initialise la session Apache Spark."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def path_exists(spark: SparkSession, path: str) -> bool:
    """Vérifie si un fichier ou dossier existe (fonctionne en local et sur HDFS)."""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(hadoop_conf)
    return fs.exists(fs_path)


def find_first_existing(spark: SparkSession, base_input: str, subdirs: list, filenames: list) -> str:
    """
    Cherche un fichier à plat dans base_input (local ./data/raw)
    ou dans les sous-dossiers HDFS (ex: hdfs:///diabete/raw/pima/...).
    """
    candidates = []
    for name in filenames:
        candidates.append(f"{base_input}/{name}")
        for sub in subdirs:
            candidates.append(f"{base_input}/{sub}/{name}")

    for path in candidates:
        if path_exists(spark, path):
            return path
    return f"{base_input}/{filenames[0]}"


def count_nulls(df: DataFrame) -> dict:
    """Compte le nombre de valeurs nulles/NaN par colonne."""
    exprs = [
        F.sum(
            F.when(F.col(c).isNull() | F.isnan(F.col(c)), 1).otherwise(0)
        ).alias(c)
        if dict(df.dtypes)[c] in ("double", "float")
        else F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ]
    row = df.select(exprs).collect()[0]
    return row.asDict()


def impute_with_median(df: DataFrame, cols: list) -> DataFrame:
    """Remplace les valeurs nulles des colonnes numériques par leur médiane."""
    for col_name in cols:
        if col_name not in df.columns:
            continue
        quantiles = df.approxQuantile(col_name, [0.5], 0.001)
        if quantiles:
            median_val = float(quantiles[0])
            print(f"    -> Imputation '{col_name}' : médiane = {median_val:.2f}")
            df = df.withColumn(
                col_name,
                F.when(
                    F.col(col_name).isNull() | F.isnan(F.col(col_name)),
                    F.lit(median_val)
                ).otherwise(F.col(col_name))
            )
    return df


def anonymize_patients(df: DataFrame, direct_id_cols: list = None) -> DataFrame:
    """
    Anonymise les dossiers patients :
      - Crée un identifiant pseudonyme irréversible `patient_id` (SHA-256 + sel)
      - Supprime toute colonne d'identification directe éventuelle
    """
    direct_id_cols = direct_id_cols or []

    existing_ids = [c for c in direct_id_cols if c in df.columns]
    if existing_ids:
        raw_id_expr = F.concat_ws("_", *[F.col(c).cast("string") for c in existing_ids])
    else:
        raw_id_expr = F.monotonically_increasing_id().cast("string")

    df = df.withColumn(
        "patient_id",
        F.substring(
            F.sha2(F.concat_ws(":", F.lit(ANONYMIZATION_SALT), raw_id_expr), 256),
            1, 16
        )
    )

    for c in existing_ids:
        df = df.drop(c)

    ordered_cols = ["patient_id"] + [c for c in df.columns if c != "patient_id"]
    return df.select(ordered_cols)


def add_bmi_category(df: DataFrame, bmi_col: str = "BMI") -> DataFrame:
    """Ajoute la catégorie OMS d'IMC (utile pour les distributions et Hive)."""
    if bmi_col not in df.columns:
        return df
    return df.withColumn(
        "BMI_Category",
        F.when(F.col(bmi_col) < 18.5, "Insuffisance ponderale")
        .when((F.col(bmi_col) >= 18.5) & (F.col(bmi_col) < 25.0), "Normal")
        .when((F.col(bmi_col) >= 25.0) & (F.col(bmi_col) < 30.0), "Surpoids")
        .otherwise("Obesite")
    )


def add_age_group(df: DataFrame, age_col: str = "Age", is_cdc_coded: bool = False) -> DataFrame:
    """
    Ajoute une tranche d'âge lisible.
    Note : dans CDC BRFSS, Age est déjà codé de 1 (18-24) à 13 (80+).
    """
    if age_col not in df.columns:
        return df

    if is_cdc_coded:
        return df.withColumn(
            "Age_Group",
            F.when(F.col(age_col) <= 2, "18-29")
            .when(F.col(age_col) <= 5, "30-44")
            .when(F.col(age_col) <= 8, "45-59")
            .when(F.col(age_col) <= 11, "60-74")
            .otherwise("75+")
        )
    else:
        return df.withColumn(
            "Age_Group",
            F.when(F.col(age_col) < 30, "<30")
            .when((F.col(age_col) >= 30) & (F.col(age_col) < 45), "30-44")
            .when((F.col(age_col) >= 45) & (F.col(age_col) < 60), "45-59")
            .otherwise("60+")
        )


def compute_descriptive_stats(
    df: DataFrame,
    target_col: str,
    numeric_cols: list,
    stats_output_dir: str,
    dataset_name: str
) -> None:
    """
    ÉTAPE 3 : Statistiques descriptives avec Spark
      1. Résumé global (count, mean, stddev, min, 25%, 50%, 75%, max)
      2. Répartition des classes (effectif + pourcentage)
      3. Moyennes et écarts-types par classe (diabétique vs non-diabétique)
      4. Distributions par tranche d'âge et par catégorie d'IMC
    """
    print(f"\n{'=' * 70}")
    print(f"ÉTAPE 3 — STATISTIQUES DESCRIPTIVES ({dataset_name})")
    print(f"{'=' * 70}")

    is_positive = F.when(F.col(target_col) >= 1, 1).otherwise(0)

    # 1. Résumé global
    print("\n[1] Résumé statistique global :")
    valid_num_cols = [c for c in numeric_cols if c in df.columns]
    summary_df = df.select(valid_num_cols).summary()
    summary_df.show(truncate=False)
    summary_df.coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{stats_output_dir}/{dataset_name}_summary_global"
    )

    # 2. Répartition des classes
    total_rows = df.count()
    print(f"\n[2] Répartition des classes ({target_col}) — Total = {total_rows} lignes :")
    class_dist = (
        df.groupBy(target_col)
        .agg(F.count("*").alias("nb_patients"))
        .withColumn("pourcentage", F.round((F.col("nb_patients") / F.lit(total_rows)) * 100, 2))
        .orderBy(target_col)
    )
    class_dist.show(truncate=False)
    class_dist.coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{stats_output_dir}/{dataset_name}_class_distribution"
    )

    # 3. Moyennes et écarts-types par classe (diabétique vs non-diabétique)
    print(f"\n[3] Moyennes par classe ({target_col}) :")
    agg_exprs = [F.count("*").alias("effectif")]
    for c in valid_num_cols:
        agg_exprs.append(F.round(F.avg(c), 2).alias(f"mean_{c}"))
        agg_exprs.append(F.round(F.stddev(c), 2).alias(f"std_{c}"))

    means_by_class = df.groupBy(target_col).agg(*agg_exprs).orderBy(target_col)
    means_by_class.show(truncate=False)
    means_by_class.coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{stats_output_dir}/{dataset_name}_means_by_class"
    )

    # 4. Distribution par tranche d'âge
    if "Age_Group" in df.columns:
        print("\n[4] Distribution et taux de diabète par tranche d'âge :")
        age_dist = (
            df.groupBy("Age_Group")
            .agg(
                F.count("*").alias("nb_patients"),
                F.sum(is_positive).alias("nb_diabetiques"),
                F.round(F.avg(is_positive) * 100, 2).alias("taux_diabete_pct"),
            )
            .orderBy("Age_Group")
        )
        age_dist.show(truncate=False)
        age_dist.coalesce(1).write.mode("overwrite").option("header", True).csv(
            f"{stats_output_dir}/{dataset_name}_dist_age"
        )

    # 5. Distribution par catégorie d'IMC
    if "BMI_Category" in df.columns:
        print("\n[5] Distribution et taux de diabète par catégorie d'IMC :")
        bmi_dist = (
            df.groupBy("BMI_Category")
            .agg(
                F.count("*").alias("nb_patients"),
                F.sum(is_positive).alias("nb_diabetiques"),
                F.round(F.avg(is_positive) * 100, 2).alias("taux_diabete_pct"),
            )
            .orderBy("taux_diabete_pct", ascending=False)
        )
        bmi_dist.show(truncate=False)
        bmi_dist.coalesce(1).write.mode("overwrite").option("header", True).csv(
            f"{stats_output_dir}/{dataset_name}_dist_bmi"
        )


def process_pima_dataset(spark: SparkSession, input_path: str, output_dir: str) -> None:
    """Pipeline complet (Étapes 2 & 3) pour Pima Indians Diabetes Database."""
    print(f"\n{'#' * 70}")
    print("TRAITEMENT DU DATASET : PIMA INDIANS DIABETES")
    print(f"Source : {input_path}")
    print(f"{'#' * 70}")

    df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    initial_count = df.count()
    print(f"Nombre de lignes brutes : {initial_count}")

    # --- ÉTAPE 2 : NETTOYAGE ---
    df = df.dropDuplicates().filter(F.col("Outcome").isNotNull())

    impossible_zero_cols = ["Glucose", "BloodPressure", "SkinThickness", "Insulin", "BMI"]
    print("\n[Nettoyage] Détection et remplacement des valeurs à 0 impossibles :")
    for col_name in impossible_zero_cols:
        if col_name in df.columns:
            zero_cnt = df.filter(F.col(col_name) == 0).count()
            print(f"  - {col_name} : {zero_cnt} valeurs à 0 détectées -> converties en NULL")
            df = df.withColumn(
                col_name,
                F.when(F.col(col_name) == 0, F.lit(None).cast(DoubleType()))
                .otherwise(F.col(col_name).cast(DoubleType()))
            )

    print("\n[Nettoyage] Valeurs manquantes avant imputation :", count_nulls(df))

    numeric_cols = [
        "Pregnancies", "Glucose", "BloodPressure", "SkinThickness",
        "Insulin", "BMI", "DiabetesPedigreeFunction", "Age"
    ]
    df = impute_with_median(df, numeric_cols)
    print("[Nettoyage] Valeurs manquantes après imputation :", count_nulls(df))

    df = anonymize_patients(df)
    df = add_bmi_category(df, "BMI")
    df = add_age_group(df, "Age", is_cdc_coded=False)

    clean_parquet_path = f"{output_dir}/pima_cleaned_parquet"
    clean_csv_path = f"{output_dir}/pima_cleaned_csv"
    df.write.mode("overwrite").parquet(clean_parquet_path)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(clean_csv_path)
    print(f"\n[OK] Données Pima nettoyées sauvegardées dans :\n  - {clean_parquet_path}\n  - {clean_csv_path}")

    # --- ÉTAPE 3 : STATISTIQUES DESCRIPTIVES ---
    compute_descriptive_stats(
        df=df,
        target_col="Outcome",
        numeric_cols=numeric_cols,
        stats_output_dir=f"{output_dir}/stats",
        dataset_name="pima"
    )


def process_cdc_dataset(spark: SparkSession, input_path: str, output_dir: str) -> None:
    """Pipeline complet (Étapes 2 & 3) pour CDC BRFSS Diabetes Health Indicators."""
    print(f"\n{'#' * 70}")
    print("TRAITEMENT DU DATASET : CDC BRFSS DIABETES HEALTH INDICATORS")
    print(f"Source : {input_path}")
    print(f"{'#' * 70}")

    df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    initial_count = df.count()
    print(f"Nombre de lignes brutes : {initial_count}")

    # --- ÉTAPE 2 : NETTOYAGE ---
    target_col = "Diabetes_binary" if "Diabetes_binary" in df.columns else "Diabetes_012"

    df = df.dropDuplicates().filter(F.col(target_col).isNotNull())
    after_dedup = df.count()
    print(f"Doublons supprimés : {initial_count - after_dedup} (reste {after_dedup} lignes)")

    if "BMI" in df.columns:
        invalid_bmi = df.filter((F.col("BMI") <= 0) | (F.col("BMI") > 100)).count()
        print(f"Valeurs d'IMC aberrantes détectées : {invalid_bmi}")
        df = df.withColumn(
            "BMI",
            F.when((F.col("BMI") <= 0) | (F.col("BMI") > 100), F.lit(None).cast(DoubleType()))
            .otherwise(F.col("BMI").cast(DoubleType()))
        )

    numeric_cols = [c for c in df.columns if c != target_col]
    df = impute_with_median(df, numeric_cols)

    df = anonymize_patients(df)
    df = add_bmi_category(df, "BMI")
    df = add_age_group(df, "Age", is_cdc_coded=True)

    clean_parquet_path = f"{output_dir}/cdc_cleaned_parquet"
    clean_csv_path = f"{output_dir}/cdc_cleaned_csv"
    df.write.mode("overwrite").parquet(clean_parquet_path)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(clean_csv_path)
    print(f"\n[OK] Données CDC nettoyées sauvegardées dans :\n  - {clean_parquet_path}\n  - {clean_csv_path}")

    # --- ÉTAPE 3 : STATISTIQUES DESCRIPTIVES ---
    key_stats_cols = ["BMI", "Age", "HighBP", "HighChol", "GenHlth", "PhysHlth", "MentHlth", "PhysActivity"]
    compute_descriptive_stats(
        df=df,
        target_col=target_col,
        numeric_cols=key_stats_cols,
        stats_output_dir=f"{output_dir}/stats",
        dataset_name="cdc_brfss"
    )


def main():
    parser = argparse.ArgumentParser(
        description="Nettoyage, anonymisation et statistiques descriptives (PySpark) — Projet Diabète"
    )
    parser.add_argument(
        "--input-dir",
        default="./data/raw",
        help="Dossier contenant les CSV bruts (défaut: ./data/raw, ou hdfs:///diabete/raw)"
    )
    parser.add_argument(
        "--output-dir",
        default="./data/clean",
        help="Dossier de sortie pour les données nettoyées et statistiques (défaut: ./data/clean, ou hdfs:///diabete/clean)"
    )
    parser.add_argument(
        "--pima-file",
        default="pima_diabetes.csv",
        help="Nom du fichier CSV Pima Indians (défaut: pima_diabetes.csv)"
    )
    parser.add_argument(
        "--cdc-file",
        default="diabetes_binary_health_indicators_BRFSS2015.csv",
        help="Nom du fichier CSV CDC BRFSS"
    )
    args = parser.parse_args()

    spark = create_spark_session()
    processed_any = False

    base_input = args.input_dir.rstrip("/")
    pima_path = find_first_existing(
        spark,
        base_input,
        subdirs=["pima"],
        filenames=[args.pima_file, "diabetes.csv"],
    )

    cdc_path = find_first_existing(
        spark,
        base_input,
        subdirs=["brfss"],
        filenames=[
            args.cdc_file,
            "diabetes_012_health_indicators_BRFSS2015.csv",
            "diabetes_binary_5050split_health_indicators_BRFSS2015.csv",
        ],
    )

    if path_exists(spark, pima_path):
        process_pima_dataset(spark, pima_path, args.output_dir.rstrip("/"))
        processed_any = True
    else:
        print(f"[INFO] Fichier Pima non trouvé ({pima_path}) — ignoré.")

    if path_exists(spark, cdc_path):
        process_cdc_dataset(spark, cdc_path, args.output_dir.rstrip("/"))
        processed_any = True
    else:
        print(f"[INFO] Fichier CDC BRFSS non trouvé ({cdc_path}) — ignoré.")

    spark.stop()

    if not processed_any:
        print(
            "\n[ERREUR] Aucun fichier CSV trouvé !\n"
            f"Placez '{args.pima_file}' et/ou '{args.cdc_file}' dans '{args.input_dir}' puis relancez le script."
        )
        sys.exit(1)

    print("\nTraitement Spark terminé avec succès.")


if __name__ == "__main__":
    main()

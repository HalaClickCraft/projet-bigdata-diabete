# Dictionnaire des Données — Prédiction du Diabète et Suivi des Maladies Chroniques

Ce document décrit les trois jeux de données chargés dans HDFS (`/diabete/raw/`) lors de la **Partie 1 (Infrastructure & Ingestion)**. Il sert de référence directe pour la **Partie 2 (Nettoyage PySpark)**, **Partie 3 (Hive)** et **Partie 4 (Spark MLlib)**.

---

## 1. Pima Indians Diabetes Database
- **Fichier** : `data/raw/pima_diabetes.csv`
- **Chemin HDFS** : `/diabete/raw/pima/pima_diabetes.csv`
- **Volume** : 768 observations × 9 colonnes (23 Ko)
- **Population** : Femmes âgées d'au moins 21 ans, d'origine Pima (Arizona, USA).
- **Source** : NIDDK / UCI / Kaggle (`uciml/pima-indians-diabetes-database`)

| Variable | Type | Unité / Valeurs | Description | Remarque Nettoyage (Membre 2) |
| :--- | :--- | :--- | :--- | :--- |
| `Pregnancies` | Integer | Nombre (≥ 0) | Nombre de grossesses | `0` est **valide** |
| `Glucose` | Integer | mg/dL | Concentration plasmatique de glucose à 2h (test OGTT) | **`0` impossible** → remplacer par médiane/moyenne |
| `BloodPressure` | Integer | mm Hg | Pression artérielle diastolique | **`0` impossible** → remplacer par médiane/moyenne |
| `SkinThickness` | Integer | mm | Épaisseur du pli cutané tricipital | **`0` impossible** → remplacer par médiane/moyenne |
| `Insulin` | Integer | µU/mL | Insuline sérique à 2h | **`0` impossible** (beaucoup de zéros) → remplacer par médiane |
| `BMI` | Float | kg/m² | Indice de Masse Corporelle (IMC) | **`0` impossible** → remplacer par médiane/moyenne |
| `DiabetesPedigreeFunction` | Float | Score (0.08–2.42) | Score de risque héréditaire (antécédents familiaux) | Valide |
| `Age` | Integer | Années | Âge de la patiente | Valide (≥ 21) |
| `Outcome` | Integer | `0` / `1` | **Cible** : `0` = non diabétique, `1` = diabétique | Aucune valeur manquante |

> **Note éthique (Membre 5)** : Biais de sélection important — le jeu ne contient que des femmes d'une seule communauté (Pima).

---

## 2. Diabetes Health Indicators — CDC BRFSS 2015
- **Fichiers** :
  - `diabetes_binary_health_indicators_BRFSS2015.csv` (253 680 lignes × 22 colonnes, cible binaire `0`/`1`)
  - `diabetes_012_health_indicators_BRFSS2015.csv` (253 680 lignes × 22 colonnes, cible 3 classes `0`/`1`/`2`)
  - `diabetes_binary_5050split_health_indicators_BRFSS2015.csv` (70 692 lignes × 22 colonnes, version équilibrée 50/50)
- **Chemin HDFS** : `/diabete/raw/brfss/`
- **Source** : CDC BRFSS 2015 / Kaggle (`alexteboul/diabetes-health-indicators-dataset`)

| Variable | Type | Valeurs | Description |
| :--- | :--- | :--- | :--- |
| `Diabetes_binary` / `Diabetes_012` | Integer | `0`/`1` (ou `0`/`1`/`2`) | **Cible** : `0` = pas de diabète, `1` = prédiabète/diabète (ou `1` = prédiabète, `2` = diabète) |
| `HighBP` | Integer | `0` / `1` | Hypertension artérielle (`1` = oui) |
| `HighChol` | Integer | `0` / `1` | Cholestérol élevé (`1` = oui) |
| `CholCheck` | Integer | `0` / `1` | Contrôle du cholestérol dans les 5 dernières années |
| `BMI` | Integer | kg/m² | Indice de Masse Corporelle |
| `Smoker` | Integer | `0` / `1` | A fumé au moins 100 cigarettes dans sa vie |
| `Stroke` | Integer | `0` / `1` | Antécédent d'AVC |
| `HeartDiseaseorAttack` | Integer | `0` / `1` | Maladie coronarienne ou infarctus du myocarde |
| `PhysActivity` | Integer | `0` / `1` | Activité physique dans les 30 derniers jours (hors travail) |
| `Fruits` | Integer | `0` / `1` | Consomme ≥ 1 fruit par jour |
| `Veggies` | Integer | `0` / `1` | Consomme ≥ 1 légume par jour |
| `HvyAlcoholConsump` | Integer | `0` / `1` | Consommation élevée d'alcool |
| `AnyHealthcare` | Integer | `0` / `1` | Dispose d'une couverture santé |
| `NoDocbcCost` | Integer | `0` / `1` | N'a pas pu consulter un médecin à cause du coût (12 derniers mois) |
| `GenHlth` | Integer | `1` à `5` | Santé générale perçue (`1` = excellente, `5` = mauvaise) |
| `MentHlth` | Integer | `0` à `30` | Jours de mauvaise santé mentale (30 derniers jours) |
| `PhysHlth` | Integer | `0` à `30` | Jours de mauvaise santé physique (30 derniers jours) |
| `DiffWalk` | Integer | `0` / `1` | Difficulté sérieuse à marcher ou monter les escaliers |
| `Sex` | Integer | `0` / `1` | `0` = femme, `1` = homme |
| `Age` | Integer | `1` à `13` | Tranche d'âge codée (`1` = 18–24 ans … `13` = ≥ 80 ans) |
| `Education` | Integer | `1` à `6` | Niveau d'études (`1` = aucun/maternelle … `6` = université) |
| `Income` | Integer | `1` à `8` | Tranche de revenu annuel (`1` < 10k\$ … `8` ≥ 75k\$) |

> **Remarque Nettoyage (Membre 2)** : Vérifier et supprimer les doublons éventuels, vérifier les valeurs extrêmes de `BMI`.

---

## 3. Diabetes 130-US Hospitals (1999–2008)
- **Fichiers** :
  - `data/raw/diabetic_data.csv` (101 766 séjours × 50 colonnes, 19.2 Mo)
  - `data/raw/IDS_mapping.csv` (table de correspondance pour les codes `admission_type_id`, `discharge_disposition_id`, `admission_source_id`)
- **Chemin HDFS** : `/diabete/raw/hospitals/`
- **Source** : UCI Machine Learning Repository (`dataset/296`)

### Principales variables
| Groupe | Variables | Description / Remarques |
| :--- | :--- | :--- |
| **Identifiants** | `encounter_id`, `patient_nbr` | Identifiant séjour et patient — **à anonymiser** (ex: hash SHA-256 ou ID synthétique `P0001`) |
| **Démographie** | `race`, `gender`, `age`, `weight` | Tranche d'âge (`[0-10)` … `[90-100)`). `weight` contient beaucoup de `?` |
| **Hospitalisation** | `admission_type_id`, `discharge_disposition_id`, `admission_source_id`, `time_in_hospital`, `payer_code`, `medical_specialty` | Codes traduits via `IDS_mapping.csv` ; durée de séjour en jours (1–14) |
| **Activité clinique** | `num_lab_procedures`, `num_procedures`, `num_medications`, `number_outpatient`, `number_emergency`, `number_inpatient`, `number_diagnoses` | Volumes d'actes, médicaments et visites antérieures |
| **Diagnostics** | `diag_1`, `diag_2`, `diag_3` | Codes CIM-9 (ICD-9) |
| **Tests biologiques** | `max_glu_serum`, `A1Cresult` | Glycémie max et hémoglobine glyquée (`>7`, `>8`, `Norm`, `None`) |
| **Traitements** | `metformin`, `repaglinide`, …, `insulin`, …, `metformin-pioglitazone`, `change`, `diabetesMed` | Statut des traitements (`No`, `Steady`, `Up`, `Down`) ; médicaments pris ou changement de traitement |
| **Cible** | `readmitted` | Réadmission : `<30` (dans les 30 jours), `>30` (après 30 jours), `NO` |

> **Remarque Nettoyage (Membre 2)** : Les valeurs manquantes sont codées par **`?`** (notamment dans `weight`, `payer_code`, `medical_specialty`, `race`, `diag_1/2/3`). Les convertir en `null`, supprimer ou imputer selon le taux de manquants, et **anonymiser `patient_nbr`**.

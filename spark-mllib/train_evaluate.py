
import sys
sys.path.insert(0, "/opt/spark")
import os
import json

from config import SILVER_V2_PATH, BUCKET
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

from config import SILVER_V2_PATH, BUCKET

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

FEATURES = ["active_power", "voltage", "intensity"]
LABEL = "is_anomaly"

MODEL_PATH = (
    f"s3a://{BUCKET}/models/smartgrid_anomaly_random_forest"
)

RESULTS_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "results"
)

METRICS_PATH = os.path.join(RESULTS_DIR, "metrics.json")

# --------------------------------------------------
# 2. INITIALISATION DE SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SmartGrid-Anomaly-Detection")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    # --------------------------------------------------
    # 3. CHARGEMENT DES DONNEES SILVER V2
    # --------------------------------------------------

    print("Loading Silver V2 data...")

    df = (
        spark.read
        .format("hudi")
        .load(SILVER_V2_PATH)
    )

    required_columns = FEATURES + [LABEL]
    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns in Silver V2: {missing_columns}"
        )

    # Conversion des colonnes en double
    for col in required_columns:
        df = df.withColumn(
            col,
            F.col(col).cast("double")
        )

    # Suppression des valeurs nulles et NaN
    for col in required_columns:
        df = df.filter(
            F.col(col).isNotNull()
            & ~F.isnan(F.col(col))
        )

    # Conservation des labels binaires
    df = df.filter(F.col(LABEL).isin(0.0, 1.0))

    df = df.withColumnRenamed(LABEL, "label")

    print("Number of valid measurements:", df.count())

    # --------------------------------------------------
    # 4. VERIFICATION DES CLASSES
    # --------------------------------------------------

    class_counts = {
        row["label"]: row["count"]
        for row in (
            df.groupBy("label")
            .count()
            .collect()
        )
    }

    print("Class distribution:", class_counts)

    if 0.0 not in class_counts or 1.0 not in class_counts:
        raise ValueError(
            "The dataset must contain normal and anomalous measurements."
        )

    # --------------------------------------------------
    # 5. SEPARATION TRAIN / TEST STRATIFIEE
    # --------------------------------------------------

    normal_df = df.filter(F.col("label") == 0.0)
    anomaly_df = df.filter(F.col("label") == 1.0)

    normal_train, normal_test = normal_df.randomSplit(
        [0.8, 0.2], seed=42
    )

    anomaly_train, anomaly_test = anomaly_df.randomSplit(
        [0.8, 0.2], seed=42
    )

    train_df = normal_train.unionByName(anomaly_train)
    test_df = normal_test.unionByName(anomaly_test)

    if train_df.filter(F.col("label") == 1.0).count() == 0:
        raise ValueError("No anomalies in the training set.")

    if test_df.filter(F.col("label") == 1.0).count() == 0:
        raise ValueError("No anomalies in the test set.")

    print("Training rows:", train_df.count())
    print("Testing rows:", test_df.count())

    # --------------------------------------------------
    # 6. CALCUL DES POIDS DES CLASSES
    # --------------------------------------------------

    train_counts = {
        row["label"]: row["count"]
        for row in (
            train_df.groupBy("label")
            .count()
            .collect()
        )
    }

    total_train = sum(train_counts.values())

    weight_normal = (
        total_train / (2.0 * train_counts[0.0])
    )

    weight_anomaly = (
        total_train / (2.0 * train_counts[1.0])
    )

    train_df = train_df.withColumn(
        "classWeight",
        F.when(
            F.col("label") == 1.0,
            F.lit(weight_anomaly)
        ).otherwise(F.lit(weight_normal))
    )

    print("Class weights calculated.")

    # --------------------------------------------------
    # 7. PREPARATION DES FEATURES
    # --------------------------------------------------

    assembler = VectorAssembler(
        inputCols=FEATURES,
        outputCol="features",
        handleInvalid="error"
    )

    # --------------------------------------------------
    # 8. MODELE RANDOM FOREST
    # --------------------------------------------------

    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="classWeight",
        numTrees=100,
        maxDepth=8,
        seed=42
    )

    pipeline = Pipeline(
        stages=[assembler, rf]
    )

    # --------------------------------------------------
    # 9. ENTRAINEMENT
    # --------------------------------------------------

    print("Training Random Forest model...")

    model = pipeline.fit(train_df)

    print("Training completed.")

    # --------------------------------------------------
    # 10. PREDICTIONS SUR LE TEST
    # --------------------------------------------------

    predictions = model.transform(test_df)

    # --------------------------------------------------
    # 11. EVALUATION
    # --------------------------------------------------

    tp = predictions.filter(
        (F.col("label") == 1.0) &
        (F.col("prediction") == 1.0)
    ).count()

    tn = predictions.filter(
        (F.col("label") == 0.0) &
        (F.col("prediction") == 0.0)
    ).count()

    fp = predictions.filter(
        (F.col("label") == 0.0) &
        (F.col("prediction") == 1.0)
    ).count()

    fn = predictions.filter(
        (F.col("label") == 1.0) &
        (F.col("prediction") == 0.0)
    ).count()

    accuracy = (tp + tn) / (tp + tn + fp + fn)

    precision = (
        tp / (tp + fp)
        if (tp + fp) > 0 else 0.0
    )

    recall = (
        tp / (tp + fn)
        if (tp + fn) > 0 else 0.0
    )

    f1_score = (
        2 * precision * recall / (precision + recall)
        if (precision + recall) > 0 else 0.0
    )

    roc_evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )

    pr_evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR"
    )

    roc_auc = roc_evaluator.evaluate(predictions)
    pr_auc = pr_evaluator.evaluate(predictions)

    # --------------------------------------------------
    # 12. AFFICHAGE DES RESULTATS
    # --------------------------------------------------

    print("\n========== MODEL EVALUATION ==========")

    print("Confusion Matrix:")
    print(f"True Positives  : {tp}")
    print(f"True Negatives  : {tn}")
    print(f"False Positives : {fp}")
    print(f"False Negatives : {fn}")

    print(f"Accuracy  : {accuracy:.4f}")
    print(f"Precision : {precision:.4f}")
    print(f"Recall    : {recall:.4f}")
    print(f"F1-score  : {f1_score:.4f}")
    print(f"ROC-AUC   : {roc_auc:.4f}")
    print(f"PR-AUC    : {pr_auc:.4f}")

    # --------------------------------------------------
    # 13. IMPORTANCE DES FEATURES
    # --------------------------------------------------

    rf_model = model.stages[-1]

    feature_importances = {
        feature: float(importance)
        for feature, importance in zip(
            FEATURES,
            rf_model.featureImportances.toArray()
        )
    }

    print("\nFeature importances:")
    for feature, importance in feature_importances.items():
        print(f"{feature}: {importance:.4f}")

    # --------------------------------------------------
    # 14. SAUVEGARDE DU MODELE
    # --------------------------------------------------

    print("\nSaving model...")

    model.write().overwrite().save(MODEL_PATH)

    print("Model saved at:", MODEL_PATH)

    # --------------------------------------------------
    # 15. SAUVEGARDE DES METRIQUES
    # --------------------------------------------------

    os.makedirs(RESULTS_DIR, exist_ok=True)

    metrics = {
        "model": "RandomForestClassifier",
        "features": FEATURES,
        "label": LABEL,
        "training_rows": train_df.count(),
        "testing_rows": test_df.count(),
        "confusion_matrix": {
            "true_positives": tp,
            "true_negatives": tn,
            "false_positives": fp,
            "false_negatives": fn
        },
        "accuracy": accuracy,
        "precision": precision,
        "recall": recall,
        "f1_score": f1_score,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "feature_importances": feature_importances
    }

    with open(METRICS_PATH, "w", encoding="utf-8") as file:
        json.dump(metrics, file, indent=4)

    print("Metrics saved at:", METRICS_PATH)

    print("\nMLlib training and evaluation completed successfully.")

finally:
    spark.stop()
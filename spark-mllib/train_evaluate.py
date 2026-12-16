
import sys
import os
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# ============================================================
# 1. CONFIGURATION
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

sys.path.insert(
    0, str(PROJECT_DIR / "data-lake")
)

from config import (
    SILVER_V2_PATH,
    BUCKET,
    configure_s3a
)

FEATURES = [
    "active_power",
    "voltage",
    "intensity"
]

LABEL = "is_anomaly"

MODEL_PATH = (
    f"s3a://{BUCKET}/models/"
    "smartgrid_anomaly_random_forest"
)

RESULTS_DIR = Path(__file__).resolve().parent / "results"
METRICS_PATH = RESULTS_DIR / "metrics.json"

# ============================================================
# 2. SESSION SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("SmartGrid-Anomaly-Detection")
    .master("local[2]")
    .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
    )
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
    )
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def class_distribution(dataset):

    return {
        int(row["label"]): row["count"]
        for row in dataset.groupBy("label").count().collect()
    }


try:

    configure_s3a(spark)

    print("=" * 60)
    print("SMART GRID - RANDOM FOREST TRAINING")
    print("=" * 60)

    print("BUCKET =", BUCKET)
    print("SOURCE =", SILVER_V2_PATH)

    # ========================================================
    # 3. CHARGEMENT SILVER HUDI
    # ========================================================

    df = (
        spark.read
        .format("hudi")
        .option("hoodie.datasource.query.type", "snapshot")
        .load(SILVER_V2_PATH)
    )

    required = FEATURES + [
        LABEL,
        "record_key",
        "event_time",
        "meter_id"
    ]

    missing = [
        name for name in required
        if name not in df.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    source_count = df.count()

    df = df.select(*required)

    # ========================================================
    # 4. PREPARATION DES DONNEES
    # ========================================================

    for name in FEATURES + [LABEL]:

        df = df.withColumn(
            name, F.col(name).cast("double")
        )

        df = df.filter(
            F.col(name).isNotNull()
            & ~F.isnan(F.col(name))
            & (F.abs(F.col(name)) != float("inf"))
        )

    df = (
        df.filter(F.col(LABEL).isin(0.0, 1.0))
        .filter(F.col("event_time").isNotNull())
        .filter(F.col("record_key").isNotNull())
        .withColumnRenamed(LABEL, "label")
        .cache()
    )

    total = df.count()

    print("SOURCE_COUNT =", source_count)
    print("VALID_COUNT =", total)

    if total == 0:
        raise RuntimeError("Empty dataset")

    unique_keys = df.select("record_key").distinct().count()

    if unique_keys != total:
        raise RuntimeError("Duplicate record keys detected")

    class_counts = class_distribution(df)

    print("CLASS_DISTRIBUTION =", class_counts)

    if set(class_counts) != {0, 1}:
        raise RuntimeError("Both classes are required")

    # ========================================================
    # 5. SEPARATION CHRONOLOGIQUE TRAIN / TEST
    # ========================================================

    timestamps = [
        row["event_time"]
        for row in (
            df.select("event_time")
            .distinct()
            .orderBy("event_time")
            .collect()
        )
    ]

    if len(timestamps) < 2:
        raise RuntimeError("Not enough timestamps")

    split_index = int(len(timestamps) * 0.8)

    split_index = max(
        1, min(split_index, len(timestamps) - 1)
    )

    cutoff = timestamps[split_index]

    train_df = df.filter(
        F.col("event_time") < F.lit(cutoff)
    ).cache()

    test_df = df.filter(
        F.col("event_time") >= F.lit(cutoff)
    ).cache()

    train_counts = class_distribution(train_df)
    test_counts = class_distribution(test_df)

    train_total = sum(train_counts.values())
    test_total = sum(test_counts.values())

    print("SPLIT_METHOD = chronological")
    print("SPLIT_CUTOFF =", cutoff)
    print("TRAIN_COUNT =", train_total)
    print("TEST_COUNT =", test_total)
    print("TRAIN_CLASSES =", train_counts)
    print("TEST_CLASSES =", test_counts)

    if set(train_counts) != {0, 1}:
        raise RuntimeError("Missing class in training set")

    if set(test_counts) != {0, 1}:
        raise RuntimeError("Missing class in testing set")

    if train_total + test_total != total:
        raise RuntimeError("Train/test count mismatch")

    overlap = (
        train_df.select("record_key")
        .join(
            test_df.select("record_key"),
            "record_key",
            "inner"
        )
        .count()
    )

    if overlap != 0:
        raise RuntimeError("Train/test data leakage")

    print("TRAIN_TEST_SPLIT_OK")

    # ========================================================
    # 6. PONDERATION DES CLASSES
    # ========================================================

    weight_normal = (
        train_total / (2.0 * train_counts[0])
    )

    weight_anomaly = (
        train_total / (2.0 * train_counts[1])
    )

    weighted_train = train_df.withColumn(
        "classWeight",
        F.when(
            F.col("label") == 1.0,
            F.lit(weight_anomaly)
        ).otherwise(F.lit(weight_normal))
    )

    print("NORMAL_WEIGHT =", weight_normal)
    print("ANOMALY_WEIGHT =", weight_anomaly)

    # ========================================================
    # 7. PIPELINE RANDOM FOREST
    # ========================================================

    assembler = VectorAssembler(
        inputCols=FEATURES,
        outputCol="features",
        handleInvalid="error"
    )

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

    print("TRAINING_STARTED")

    model = pipeline.fit(weighted_train)

    print("TRAINING_COMPLETED")

    # ========================================================
    # 8. EVALUATION SUR TEST UNIQUEMENT
    # ========================================================

    predictions = model.transform(test_df).cache()

    confusion = {
        (int(row["label"]), int(row["prediction"])):
            row["count"]
        for row in (
            predictions
            .groupBy("label", "prediction")
            .count()
            .collect()
        )
    }

    tp = confusion.get((1, 1), 0)
    tn = confusion.get((0, 0), 0)
    fp = confusion.get((0, 1), 0)
    fn = confusion.get((1, 0), 0)

    if tp + tn + fp + fn != test_total:
        raise RuntimeError("Confusion matrix mismatch")

    accuracy = (tp + tn) / test_total

    precision = (
        tp / (tp + fp)
        if tp + fp else 0.0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn else 0.0
    )

    f1_score = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0.0
    )

    roc_auc = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    ).evaluate(predictions)

    pr_auc = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR"
    ).evaluate(predictions)

    baseline_accuracy = test_counts[0] / test_total

    print("\n========== MODEL EVALUATION ==========")

    print("TP =", tp)
    print("TN =", tn)
    print("FP =", fp)
    print("FN =", fn)

    print(f"Accuracy          : {accuracy:.4f}")
    print(f"Baseline accuracy : {baseline_accuracy:.4f}")
    print(f"Precision         : {precision:.4f}")
    print(f"Recall            : {recall:.4f}")
    print(f"F1-score          : {f1_score:.4f}")
    print(f"ROC-AUC           : {roc_auc:.4f}")
    print(f"PR-AUC            : {pr_auc:.4f}")

    # ========================================================
    # 9. FEATURE IMPORTANCE
    # ========================================================

    rf_model = model.stages[-1]

    feature_importances = {
        feature: float(importance)
        for feature, importance in zip(
            FEATURES,
            rf_model.featureImportances.toArray()
        )
    }

    print("\nFEATURE_IMPORTANCES")

    for name, importance in feature_importances.items():

        print(f"{name}: {importance:.4f}")

    # ========================================================
    # 10. SAUVEGARDE DU MODELE DANS SILO
    # ========================================================

    model.write().overwrite().save(MODEL_PATH)

    print("MODEL_SAVED =", MODEL_PATH)

    # Verification par rechargement
    loaded_model = PipelineModel.load(MODEL_PATH)

    reloaded_predictions = (
        loaded_model.transform(test_df)
        .select("record_key", "prediction")
        .withColumnRenamed(
            "prediction", "reloaded_prediction"
        )
    )

    mismatches = (
        predictions.select("record_key", "prediction")
        .join(
            reloaded_predictions,
            "record_key",
            "inner"
        )
        .filter(
            F.col("prediction")
            != F.col("reloaded_prediction")
        )
        .count()
    )

    if mismatches != 0:
        raise RuntimeError("Reloaded model mismatch")

    print("MODEL_RELOAD_VERIFIED")

    # ========================================================
    # 11. SAUVEGARDE DES METRIQUES
    # ========================================================

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    metrics = {
        "model": "RandomForestClassifier",
        "features": FEATURES,
        "label": LABEL,
        "num_trees": 100,
        "max_depth": 8,
        "split_method": "chronological",
        "split_cutoff": str(cutoff),
        "source": SILVER_V2_PATH,
        "total_rows": total,
        "training_rows": train_total,
        "testing_rows": test_total,
        "class_distribution": class_counts,
        "training_classes": train_counts,
        "testing_classes": test_counts,
        "class_weights": {
            "normal": weight_normal,
            "anomaly": weight_anomaly
        },
        "confusion_matrix": {
            "true_positives": tp,
            "true_negatives": tn,
            "false_positives": fp,
            "false_negatives": fn
        },
        "accuracy": accuracy,
        "baseline_accuracy": baseline_accuracy,
        "precision": precision,
        "recall": recall,
        "f1_score": f1_score,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "feature_importances": feature_importances,
        "model_path": MODEL_PATH
    }

    with open(
        METRICS_PATH,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(metrics, file, indent=4)

    print("METRICS_SAVED =", METRICS_PATH)

    predictions.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    df.unpersist()

    print("\nMLLIB_TRAINING_OK")

finally:

    spark.stop()

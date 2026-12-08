
import sys
sys.path.insert(0, "/opt/spark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

from config import SILVER_V2_PATH, BUCKET


# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

MODEL_PATH = (
    f"s3a://{BUCKET}/models/smartgrid_anomaly_random_forest"
)

OUTPUT_PATH = (
    f"s3a://{BUCKET}/ml/predictions/anomaly_detection"
)

FEATURES = ["active_power", "voltage", "intensity"]


# --------------------------------------------------
# 2. INITIALISATION DE SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SmartGrid-Anomaly-Prediction")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # --------------------------------------------------
    # 3. CHARGEMENT DU MODELE
    # --------------------------------------------------

    print("Loading trained Random Forest model...")

    model = PipelineModel.load(MODEL_PATH)

    print("Model loaded successfully.")

    # --------------------------------------------------
    # 4. CHARGEMENT DES DONNEES
    # --------------------------------------------------

    print("Loading Silver V2 measurements...")

    df = (
        spark.read
        .format("hudi")
        .load(SILVER_V2_PATH)
    )

    missing_columns = [
        col for col in FEATURES
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing feature columns: {missing_columns}"
        )

    # --------------------------------------------------
    # 5. PREPARATION DES DONNEES
    # --------------------------------------------------

    for col in FEATURES:
        df = df.withColumn(
            col,
            F.col(col).cast("double")
        )

    for col in FEATURES:
        df = df.filter(
            F.col(col).isNotNull()
            & ~F.isnan(F.col(col))
        )

    # --------------------------------------------------
    # 6. PREDICTION
    # --------------------------------------------------

    print("Detecting anomalies...")

    predictions = model.transform(df)

    # Probabilité de la classe anomalie (classe 1)
    predictions = predictions.withColumn(
        "anomaly_probability",
        vector_to_array(
            F.col("probability")
        )[1]
    )

    # Interprétation du résultat
    predictions = predictions.withColumn(
        "anomaly_status",
        F.when(
            F.col("prediction") == 1.0,
            "ANOMALY"
        ).otherwise("NORMAL")
    )

    # --------------------------------------------------
    # 7. SELECTION DES RESULTATS
    # --------------------------------------------------

    result = predictions.select(
        "*",
        F.col("prediction").alias("predicted_anomaly")
    ).drop(
        "features",
        "rawPrediction",
        "probability",
        "prediction"
    )

    # --------------------------------------------------
    # 8. AFFICHAGE DES RESULTATS
    # --------------------------------------------------

    print("\n========== ANOMALY DETECTION RESULTS ==========")

    result.select(
        *FEATURES,
        "anomaly_probability",
        "predicted_anomaly",
        "anomaly_status"
    ).show(20, truncate=False)

    # --------------------------------------------------
    # 9. STATISTIQUES
    # --------------------------------------------------

    total = result.count()

    anomalies = result.filter(
        F.col("predicted_anomaly") == 1.0
    ).count()

    normal = total - anomalies

    print("\n========== DETECTION SUMMARY ==========")
    print("Total measurements:", total)
    print("Normal measurements:", normal)
    print("Detected anomalies:", anomalies)

    if total > 0:
        print(
            "Anomaly rate: {:.2f}%".format(
                anomalies / total * 100
            )
        )

    # --------------------------------------------------
    # 10. SAUVEGARDE DES PREDICTIONS
    # --------------------------------------------------

    print("\nSaving predictions...")

    (
        result.write
        .mode("overwrite")
        .parquet(OUTPUT_PATH)
    )

    print("Predictions saved at:", OUTPUT_PATH)

    print("\nAnomaly detection completed successfully.")

finally:
    spark.stop()

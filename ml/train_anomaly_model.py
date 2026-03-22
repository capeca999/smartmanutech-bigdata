from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when


INPUT_FILE = "data/processed/powerbi_events.csv"
OUTPUT_PREDICTIONS_FILE = "data/processed/powerbi_predictions.csv"


def main():
    spark = (
        SparkSession.builder
        .appName("SmartManuTechAnomalyTraining")
        .master("local[*]")
        .getOrCreate()
    )

    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator

    df = spark.read.csv(INPUT_FILE, header=True, inferSchema=True)

    df = df.withColumn(
        "label",
        when(col("anomaly") == True, 1).otherwise(0)
    )

    feature_columns = [
        "temperature",
        "vibration",
        "production_speed",
        "energy_consumption"
    ]

    base_df = df.select(
        "machine_id",
        "timestamp",
        "temperature",
        "vibration",
        "production_speed",
        "energy_consumption",
        "error_code",
        "anomaly",
        "label"
    ).dropna()

    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol="features"
    )

    assembled_df = assembler.transform(base_df)

    train_df, test_df = assembled_df.randomSplit([0.8, 0.2], seed=42)

    model = LogisticRegression(featuresCol="features", labelCol="label")
    trained_model = model.fit(train_df)

    predictions = trained_model.transform(test_df)

    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )

    auc = evaluator.evaluate(predictions)

    print(f"AUC del modelo: {auc:.4f}")
    print("Coeficientes del modelo:")
    print(trained_model.coefficients)
    print("Intercept:")
    print(trained_model.intercept)

    predictions.select(
        "machine_id",
        "timestamp",
        "temperature",
        "vibration",
        "production_speed",
        "energy_consumption",
        "error_code",
        "anomaly",
        "label",
        "prediction",
        "probability"
    ).show(20, truncate=False)

    pdf = predictions.select(
        "machine_id",
        "timestamp",
        "temperature",
        "vibration",
        "production_speed",
        "energy_consumption",
        "error_code",
        "anomaly",
        "label",
        "prediction",
        "probability"
    ).toPandas()

    pdf["predicted_anomaly"] = pdf["prediction"].astype(int)
    pdf["predicted_probability"] = pdf["probability"].apply(
        lambda x: float(x[1]) if x is not None else None
    )

    pdf = pdf.drop(columns=["probability", "prediction"])

    Path("data/processed").mkdir(parents=True, exist_ok=True)
    pdf.to_csv(OUTPUT_PREDICTIONS_FILE, index=False, encoding="utf-8")

    print(f"Predicciones guardadas en: {OUTPUT_PREDICTIONS_FILE}")

    spark.stop()


if __name__ == "__main__":
    main()
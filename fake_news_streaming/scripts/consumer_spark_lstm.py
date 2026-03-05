#!/usr/bin/env python3
"""
===========================================
Vietnamese Fake News Detection - Spark Streaming Consumer
PhoBERT + BiLSTM (3-class classification: SUPPORT / REFUTE / NEI)
===========================================
"""

import os
import json
import torch
import torch.nn as nn
import logging
import pandas as pd
import glob
import re

# ✅ HuggingFace offline mode - use cached models if available
os.environ["HF_HUB_OFFLINE"] = os.getenv("HF_HUB_OFFLINE", "0")
os.environ["TRANSFORMERS_OFFLINE"] = os.getenv("TRANSFORMERS_OFFLINE", "0")

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, lit, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType
)
from pyspark.sql.functions import pandas_udf
from transformers import AutoTokenizer, AutoModel
from transformers.modeling_outputs import SequenceClassifierOutput

# =========================
# Logging
# =========================
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# =========================
# Config
# =========================
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fake-news-input")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/tmp/fake_news_checkpoint")
# ✅ Sử dụng checkpoint 3-class từ notebook
MODEL_PATH = os.getenv("MODEL_PATH", "/app/result/phobert_bilstm_checkpoint.pt")

POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/airflow")
POSTGRES_USER = os.getenv("POSTGRES_USER", "airflow")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "airflow")

MAX_LENGTH = int(os.getenv("MAX_LENGTH", "256"))

# ⭐ 3-CLASS CONFIGURATION (matching notebook)
NUM_LABELS = 3
LABEL_NAMES = {0: 'SUPPORT', 1: 'REFUTE', 2: 'NEI'}
LABEL_DISPLAY = {
    0: "SUPPORT ✅ (Được hỗ trợ)",
    1: "REFUTE 🚫 (Bị bác bỏ)",
    2: "NEI ❓ (Không đủ thông tin)"
}

# ⭐ BiLSTM CONFIGURATION (matching notebook)
MODEL_NAME = "vinai/phobert-base"
LSTM_HIDDEN = int(os.getenv("LSTM_HIDDEN", "256"))
LSTM_LAYERS = int(os.getenv("LSTM_LAYERS", "2"))
DROPOUT = float(os.getenv("DROPOUT", "0.3"))


# =========================
# PhoBERT + BiLSTM Model (matching notebook architecture)
# =========================
class PhoBERTBiLSTM(nn.Module):
    """PhoBERT + BiLSTM for Vietnamese Fake News Detection (3-class)"""

    def __init__(self, model_name, num_labels=3, lstm_hidden=256, lstm_layers=2, dropout=0.3):
        super().__init__()

        # Backbone: PhoBERT
        self.backbone = AutoModel.from_pretrained(model_name)
        self.hidden_size = self.backbone.config.hidden_size  # 768

        # BiLSTM layer
        self.bilstm = nn.LSTM(
            input_size=self.hidden_size,
            hidden_size=lstm_hidden,
            num_layers=lstm_layers,
            batch_first=True,
            bidirectional=True,
            dropout=dropout if lstm_layers > 1 else 0
        )

        # Attention layer
        self.attention = nn.Sequential(
            nn.Linear(lstm_hidden * 2, lstm_hidden),
            nn.Tanh(),
            nn.Linear(lstm_hidden, 1),
            nn.Softmax(dim=1)
        )

        # Classification head
        self.classifier = nn.Sequential(
            nn.Dropout(dropout),
            nn.Linear(lstm_hidden * 2, lstm_hidden),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(lstm_hidden, num_labels)
        )

        self.num_labels = num_labels
        self.config = self.backbone.config

    def forward(self, input_ids, attention_mask, labels=None):
        # PhoBERT embeddings
        outputs = self.backbone(input_ids=input_ids, attention_mask=attention_mask)
        sequence_output = outputs.last_hidden_state if hasattr(outputs, 'last_hidden_state') else outputs[0]

        # BiLSTM
        lstm_out, _ = self.bilstm(sequence_output)

        # Attention pooling
        attention_weights = self.attention(lstm_out)
        context_vector = torch.sum(attention_weights * lstm_out, dim=1)

        # Classification
        logits = self.classifier(context_vector)

        # Loss
        loss = None
        if labels is not None:
            loss_fn = nn.CrossEntropyLoss()
            loss = loss_fn(logits, labels)

        return SequenceClassifierOutput(loss=loss, logits=logits, hidden_states=None, attentions=None)


# =========================
# Model Manager (singleton per executor)
# =========================
class ModelManager:
    _instance = None
    _model = None
    _tokenizer = None
    _device = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def initialize(self, model_path: str):
        if self._model is not None and self._tokenizer is not None:
            return

        logger.info("🔄 Initializing PhoBERT + BiLSTM model (3-class)...")
        self._device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        logger.info(f"📱 Device: {self._device}")

        # ✅ Tokenizer cho PhoBERT
        self._tokenizer = AutoTokenizer.from_pretrained(MODEL_NAME)
        logger.info(f"✅ Tokenizer loaded: {MODEL_NAME}")

        # ✅ Model 3-class classification
        self._model = PhoBERTBiLSTM(
            model_name=MODEL_NAME,
            num_labels=NUM_LABELS,
            lstm_hidden=LSTM_HIDDEN,
            lstm_layers=LSTM_LAYERS,
            dropout=DROPOUT
        )

        # ✅ Load checkpoint
        if os.path.exists(model_path):
            # ✅ Load checkpoint with weights_only=False to support numpy types
            ckpt = torch.load(model_path, map_location=self._device, weights_only=False)
            if isinstance(ckpt, dict):
                if "state_dict" in ckpt:
                    self._model.load_state_dict(ckpt["state_dict"], strict=False)
                elif "model_state_dict" in ckpt:
                    self._model.load_state_dict(ckpt["model_state_dict"], strict=False)
                else:
                    self._model.load_state_dict(ckpt, strict=False)
            else:
                self._model.load_state_dict(ckpt, strict=False)
            logger.info(f"✅ Model weights loaded from: {model_path}")
        else:
            logger.warning(f"⚠️ Model file not found: {model_path} -> using random weights")

        self._model.to(self._device)
        self._model.eval()
        logger.info(f"✅ Model initialized with {NUM_LABELS} classes: {list(LABEL_NAMES.values())}")

    def predict_batch(self, texts, max_length=MAX_LENGTH):
        """
        Batch predict: list[str] -> (preds[int], confs[float], labels[str])
        Returns: predictions (0, 1, 2), confidence scores, label names
        """
        if self._model is None:
            self.initialize(MODEL_PATH)

        # Sanitize và chuẩn hóa text
        cleaned = []
        for t in texts:
            if t is None:
                cleaned.append("")
            else:
                s = str(t).strip()
                s = re.sub(r'\s+', ' ', s)
                cleaned.append("" if s.lower() == "nan" else s)

        # Nếu text rỗng -> default
        if all(len(x.strip()) == 0 for x in cleaned):
            preds = [2] * len(cleaned)  # Default to NEI
            confs = [0.33] * len(cleaned)
            labels = [LABEL_NAMES[2]] * len(cleaned)
            return preds, confs, labels

        with torch.no_grad():
            # ✅ Tokenize với AutoTokenizer
            encoding = self._tokenizer(
                cleaned,
                padding=True,
                truncation=True,
                max_length=max_length,
                return_tensors="pt"
            )

            input_ids = encoding['input_ids'].to(self._device)
            attention_mask = encoding['attention_mask'].to(self._device)

            # Forward pass
            outputs = self._model(input_ids=input_ids, attention_mask=attention_mask)
            logits = outputs.logits

            # ✅ Softmax để lấy probabilities cho 3 classes
            probs = torch.softmax(logits, dim=1)
            
            # Lấy class có probability cao nhất
            confidences, predictions = torch.max(probs, dim=1)
            
            predictions = predictions.cpu().numpy().tolist()
            confidences = confidences.cpu().numpy().tolist()

        # Map to label names
        labels = [LABEL_NAMES[p] for p in predictions]
        
        return predictions, confidences, labels


model_manager = ModelManager()


# =========================
# Spark session
# =========================
def create_spark_session():
    return (SparkSession.builder
        .appName("FakeNewsDetection-3Class-Streaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,"
            "org.postgresql:postgresql:42.6.0"
        )
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_PATH)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.backpressure.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate())


def get_kafka_schema():
    """Schema cho messages từ Kafka - format mới với Statement + Evidence"""
    return StructType([
        StructField("news_id", StringType(), True),
        StructField("statement", StringType(), True),
        StructField("evidence", StringType(), True),
        StructField("text", StringType(), True),
        StructField("labels", IntegerType(), True),  # 0: SUPPORT, 1: REFUTE, 2: NEI
        StructField("kafka_timestamp", StringType(), True),
        StructField("index", IntegerType(), True),
        StructField("batch_id", StringType(), True),
        StructField("source_file", StringType(), True)
    ])


# =========================
# MAIN - KAFKA STREAMING MODE
# =========================
def main():
    logger.info("=" * 60)
    logger.info("🚀 Starting Vietnamese Fake News Detection (3-Class)")
    logger.info(f"   Model: PhoBERT + BiLSTM")
    logger.info(f"   Labels: {list(LABEL_NAMES.values())}")
    logger.info(f"   Kafka: {KAFKA_BROKER} / {KAFKA_TOPIC}")
    logger.info("=" * 60)

    model_manager.initialize(MODEL_PATH)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("✅ Spark session created")

    # ✅ Vectorized pandas_udf (batch inference) - 3 class output
    pred_schema = StructType([
        StructField("prediction", IntegerType(), True),
        StructField("confidence", FloatType(), True),
        StructField("prediction_label", StringType(), True)
    ])

    @pandas_udf(pred_schema)
    def predict_udf(texts: pd.Series) -> pd.DataFrame:
        preds, confs, labels = model_manager.predict_batch(texts.tolist(), max_length=MAX_LENGTH)
        return pd.DataFrame({
            "prediction": preds, 
            "confidence": confs,
            "prediction_label": labels
        })

    # ==========================================
    # KAFKA STREAMING
    # ==========================================
    logger.info("📡 Connecting to Kafka stream...")
    
    kafka_schema = get_kafka_schema()
    
    kafka_df = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    
    parsed_df = (kafka_df
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), kafka_schema).alias("data"))
        .select("data.*")
    )
    
    logger.info("✅ Kafka stream connected!")
    
    # Hàm xử lý mỗi micro-batch
    def process_batch(batch_df, batch_id):
        if batch_df.count() == 0:
            logger.info(f"⏭️ Batch {batch_id}: No new data")
            return
            
        logger.info(f"📦 Processing batch {batch_id} with {batch_df.count()} records...")
        
        # Dự đoán với 3 classes
        predicted_df = (batch_df
            .withColumn("prediction_result", predict_udf(col("text")))
            .select(
                col("news_id"),
                col("statement"),
                col("evidence"),
                col("text"),
                col("labels").alias("ground_truth"),
                col("prediction_result.prediction").alias("prediction"),
                col("prediction_result.confidence").alias("confidence"),
                col("prediction_result.prediction_label").alias("prediction_label"),
                col("batch_id"),
                current_timestamp().alias("processed_at"),
                to_timestamp(col("kafka_timestamp")).alias("kafka_timestamp")
            )
            .withColumn("model_name", lit("phobert-bilstm-3class"))
            # Add ground_truth_label
            .withColumn("ground_truth_label", 
                lit(None).cast(StringType()))  # Will be populated below
        )
        
        # Hiển thị kết quả
        predicted_df.show(10, truncate=50)
        
        # Tính accuracy nếu có ground_truth
        result_df = predicted_df.toPandas()
        
        # Map ground_truth to label names
        result_df['ground_truth_label'] = result_df['ground_truth'].map(LABEL_NAMES)
        
        if 'ground_truth' in result_df.columns and result_df['ground_truth'].notna().any():
            valid_df = result_df[result_df['ground_truth'].notna()]
            correct = (valid_df['ground_truth'] == valid_df['prediction']).sum()
            total = len(valid_df)
            if total > 0:
                accuracy = correct / total * 100
                logger.info(f"📊 Batch {batch_id} Accuracy: {accuracy:.2f}% ({correct}/{total})")
                
                # Show per-class accuracy
                for label_id, label_name in LABEL_NAMES.items():
                    class_df = valid_df[valid_df['ground_truth'] == label_id]
                    if len(class_df) > 0:
                        class_correct = (class_df['prediction'] == label_id).sum()
                        class_acc = class_correct / len(class_df) * 100
                        logger.info(f"   {label_name}: {class_acc:.1f}% ({class_correct}/{len(class_df)})")
        
        # Lưu vào PostgreSQL
        try:
            # Convert back to Spark DataFrame with updated ground_truth_label
            spark_result_df = spark.createDataFrame(result_df)
            
            (spark_result_df.write
                .format("jdbc")
                .option("url", POSTGRES_URL)
                .option("dbtable", "fake_news_predictions")
                .option("user", POSTGRES_USER)
                .option("password", POSTGRES_PASSWORD)
                .option("driver", "org.postgresql.Driver")
                .mode("append")
                .save()
            )
            logger.info(f"✅ Batch {batch_id} saved to PostgreSQL!")
        except Exception as e:
            logger.error(f"❌ Error saving batch {batch_id}: {e}")
    
    # Chạy streaming query
    logger.info("🔄 Starting streaming query (waiting for new data)...")
    query = (parsed_df.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )
    
    logger.info("✅ Streaming started! Consumer will process data automatically when available.")
    logger.info(f"   Labels: {LABEL_DISPLAY}")
    logger.info("   Press Ctrl+C to stop.")
    
    query.awaitTermination()


if __name__ == "__main__":
    main()

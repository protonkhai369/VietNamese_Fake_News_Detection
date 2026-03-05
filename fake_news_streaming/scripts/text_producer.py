#!/usr/bin/env python3
"""
===========================================
Vietnamese Fake News Detection - Kafka Producer
Đọc dữ liệu tin tức và stream vào Kafka topic
Hỗ trợ format mới: Statement + Evidence (3-class classification)
===========================================

Labels (3-class matching PhoBERT notebook):
- 0: SUPPORT (Tin được hỗ trợ)
- 1: REFUTE (Tin bị bác bỏ)
- 2: NEI (Không đủ thông tin)

CSV Format: Statement, Evidence, labels
"""

import json
import time
import argparse
import pandas as pd
from kafka import KafkaProducer
from datetime import datetime
import hashlib
import logging
import os
import random
import glob
import re
from pathlib import Path

# Cấu hình logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Cấu hình mặc định
DEFAULT_KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "fake-news-input")
DEFAULT_DATA_PATH = os.getenv("DATA_PATH", "/app/data/holdout_1000_records.csv")
DEFAULT_DATASET_PATH = os.getenv("DATASET_PATH", "/app/Dataset")

# ⭐ Label mapping (matching notebook)
LABEL_NAMES = {0: 'SUPPORT', 1: 'REFUTE', 2: 'NEI'}
LABEL_DISPLAY = {
    0: "SUPPORT ✅ (Được hỗ trợ)",
    1: "REFUTE 🚫 (Bị bác bỏ)",
    2: "NEI ❓ (Không đủ thông tin)"
}


class FakeNewsProducer:
    """Producer để stream tin tức vào Kafka cho việc phát hiện tin giả (3-class)"""
    
    def __init__(self, kafka_broker: str, topic: str):
        """
        Khởi tạo Kafka Producer
        
        Args:
            kafka_broker: Địa chỉ Kafka broker (host:port)
            topic: Tên Kafka topic để publish messages
        """
        self.topic = topic
        self.kafka_broker = kafka_broker
        self.producer = None
        self._connect()
    
    def _connect(self):
        """Kết nối tới Kafka broker với retry logic"""
        max_retries = 5
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=[self.kafka_broker],
                    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    max_block_ms=30000
                )
                logger.info(f"✅ Kết nối Kafka thành công: {self.kafka_broker}")
                logger.info(f"📤 Topic: {self.topic}")
                return
            except Exception as e:
                logger.warning(f"⚠️ Lần thử {attempt + 1}/{max_retries} thất bại: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    raise ConnectionError(f"Không thể kết nối Kafka sau {max_retries} lần thử")
    
    def generate_news_id(self, text: str, timestamp: str) -> str:
        """Tạo unique ID cho mỗi tin tức"""
        content = f"{text[:100]}{timestamp}"
        return hashlib.md5(content.encode()).hexdigest()[:16]
    
    def send_message(self, message: dict) -> bool:
        """Gửi message vào Kafka topic"""
        news_id = message.get("news_id", "unknown")
        try:
            future = self.producer.send(
                self.topic,
                key=news_id,
                value=message
            )
            future.get(timeout=10)
            return True
        except Exception as e:
            logger.error(f"❌ Lỗi gửi message {news_id}: {e}")
            return False
    
    def clean_text(self, text):
        """Clean và normalize text"""
        if not text or pd.isna(text):
            return ""
        text = str(text).strip()
        text = re.sub(r'\s+', ' ', text)
        text = re.sub(r'http\S+', '', text)
        return text.strip()
    
    def load_csv_data(self, csv_path: str) -> pd.DataFrame:
        """
        Đọc dữ liệu từ CSV file - hỗ trợ cả format cũ và mới
        
        Format mới: Statement, Evidence, labels (3-class)
        Format cũ: text, label, domain (2-class)
        """
        logger.info(f"📂 Đang đọc dữ liệu từ: {csv_path}")
        
        # Try multiple encodings
        encodings_to_try = ['utf-8', 'utf-8-sig', 'latin-1', 'cp1252', 'iso-8859-1']
        df = None
        for enc in encodings_to_try:
            try:
                df = pd.read_csv(csv_path, encoding=enc)
                logger.info(f"✅ Đọc file thành công với encoding: {enc}")
                break
            except Exception as e:
                logger.debug(f"Encoding {enc} failed: {e}")
                continue
        
        if df is None:
            raise ValueError(f"Không thể đọc file CSV với bất kỳ encoding nào")
        
        logger.info(f"📊 Columns: {df.columns.tolist()}")
        
        # Detect format và normalize
        if 'Statement' in df.columns and 'Evidence' in df.columns:
            # ✅ Format mới: Statement + Evidence (3-class)
            logger.info("📋 Detected format: Statement + Evidence (3-class)")
            
            # Clean Statement và Evidence
            df['statement'] = df['Statement'].apply(self.clean_text)
            df['evidence'] = df['Evidence'].apply(self.clean_text)
            
            # Combine thành text
            df['text'] = df.apply(
                lambda row: f"{row['statement']} [SEP] {row['evidence']}", 
                axis=1
            )
            
            # Normalize labels column name
            if 'labels' in df.columns:
                df['label'] = df['labels']
            
            df['format'] = 'statement_evidence'
            
        elif 'text' in df.columns:
            # Format cũ: text only
            logger.info("📋 Detected format: text only (legacy)")
            df['text'] = df['text'].apply(self.clean_text)
            df['statement'] = df['text']
            df['evidence'] = ''
            df['format'] = 'text_only'
        else:
            raise ValueError("CSV phải có columns: (Statement + Evidence) hoặc (text)")
        
        # Ensure label column exists
        if 'label' not in df.columns:
            df['label'] = -1
        
        # Loại bỏ các dòng có text rỗng
        df = df[df['text'].str.len() > 10]
        
        # Log label distribution
        label_counts = df['label'].value_counts()
        logger.info(f"📊 Đã tải {len(df)} bản ghi hợp lệ")
        logger.info("📊 Label distribution:")
        for label_id, count in label_counts.items():
            label_name = LABEL_NAMES.get(label_id, 'Unknown')
            logger.info(f"   {label_name} ({label_id}): {count} ({count/len(df)*100:.1f}%)")
        
        return df
    
    def create_message(self, row: pd.Series, index: int) -> dict:
        """
        Tạo message từ một dòng dữ liệu CSV - format mới với Statement + Evidence
        """
        timestamp = datetime.now().isoformat()
        text = str(row.get('text', '')).strip()
        
        news_id = self.generate_news_id(text, timestamp)
        
        # Lấy label (0: SUPPORT, 1: REFUTE, 2: NEI)
        try:
            label = int(row.get('label', -1))
        except (ValueError, TypeError):
            label = -1
        
        message = {
            "news_id": news_id,
            "statement": str(row.get('statement', '')).strip(),
            "evidence": str(row.get('evidence', '')).strip(),
            "text": text,  # Combined text: "statement [SEP] evidence"
            "labels": label,  # 0: SUPPORT, 1: REFUTE, 2: NEI
            "kafka_timestamp": timestamp,
            "index": index,
            "batch_id": f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            "source_file": str(row.get('source_file', 'csv'))
        }
        
        return message
    
    def stream_from_csv(self, csv_path: str, delay: float = 1.0, limit: int = None, shuffle: bool = False):
        """
        Stream dữ liệu từ CSV file vào Kafka
        
        Args:
            csv_path: Đường dẫn tới file CSV
            delay: Thời gian chờ giữa các message (giây)
            limit: Giới hạn số lượng message (None = tất cả)
            shuffle: Xáo trộn thứ tự tin tức
        """
        df = self.load_csv_data(csv_path)
        
        # Xáo trộn nếu cần
        if shuffle:
            df = df.sample(frac=1).reset_index(drop=True)
            logger.info("🔀 Đã xáo trộn dữ liệu")
        
        # Giới hạn số lượng nếu cần
        if limit and limit < len(df):
            df = df.head(limit)
            logger.info(f"📊 Giới hạn còn {len(df)} bản ghi")
        
        total = len(df)
        sent_count = 0
        failed_count = 0
        
        logger.info(f"🚀 Bắt đầu stream {total} tin tức (3-class: SUPPORT/REFUTE/NEI)...")
        start_time = time.time()
        
        for idx, row in df.iterrows():
            message = self.create_message(row, idx)
            
            if self.send_message(message):
                sent_count += 1
                # Log label name
                label_name = LABEL_NAMES.get(message['labels'], 'Unknown')
                logger.debug(f"📤 [{label_name}] ID: {message['news_id']}")
            else:
                failed_count += 1
            
            # Log tiến độ mỗi 10 tin
            if sent_count % 10 == 0:
                elapsed = time.time() - start_time
                rate = sent_count / elapsed if elapsed > 0 else 0
                logger.info(f"📤 Đã gửi: {sent_count}/{total} | Thất bại: {failed_count} | Tốc độ: {rate:.1f} msg/s")
            
            time.sleep(delay)
        
        self.producer.flush()
        
        elapsed = time.time() - start_time
        logger.info(f"✅ Hoàn thành! Đã gửi: {sent_count} | Thất bại: {failed_count} | Thời gian: {elapsed:.1f}s")
        
        # Thống kê chi tiết
        logger.info("📊 Thống kê theo label:")
        for label_id, label_name in LABEL_NAMES.items():
            count = len(df[df['label'] == label_id])
            logger.info(f"   - {label_name}: {count} tin")
    
    def stream_continuous(self, csv_path: str, duration_minutes: int = 30, delay: float = 0.5):
        """Stream liên tục trong khoảng thời gian nhất định"""
        df = self.load_csv_data(csv_path)
        
        logger.info(f"🔄 Bắt đầu stream liên tục trong {duration_minutes} phút...")
        
        start_time = time.time()
        end_time = start_time + (duration_minutes * 60)
        
        idx = 0
        sent_count = 0
        round_count = 1
        
        while time.time() < end_time:
            if idx >= len(df):
                idx = 0
                round_count += 1
                logger.info(f"🔁 Bắt đầu vòng lặp {round_count}")
            
            row = df.iloc[idx]
            message = self.create_message(row, idx)
            message["round"] = round_count
            
            if self.send_message(message):
                sent_count += 1
            
            idx += 1
            
            if sent_count % 50 == 0:
                elapsed = (time.time() - start_time) / 60
                remaining = duration_minutes - elapsed
                logger.info(f"📊 Đã gửi: {sent_count} | Thời gian còn: {remaining:.1f} phút")
            
            time.sleep(delay)
        
        self.producer.flush()
        
        elapsed = (time.time() - start_time) / 60
        logger.info(f"✅ Hoàn thành stream liên tục! Tổng: {sent_count} tin | Thời gian: {elapsed:.1f} phút")
    
    def send_single_text(self, text: str, statement: str = None, evidence: str = None):
        """
        Gửi một tin tức đơn lẻ vào Kafka
        
        Args:
            text: Nội dung tin tức (hoặc để trống nếu có statement+evidence)
            statement: Statement riêng
            evidence: Evidence riêng
        """
        timestamp = datetime.now().isoformat()
        
        # Build text từ statement + evidence nếu có
        if statement and evidence:
            combined_text = f"{statement.strip()} [SEP] {evidence.strip()}"
        else:
            combined_text = text
            statement = text
            evidence = ""
        
        news_id = self.generate_news_id(combined_text, timestamp)
        
        message = {
            "news_id": news_id,
            "statement": statement,
            "evidence": evidence,
            "text": combined_text,
            "labels": -1,  # Unknown label
            "kafka_timestamp": timestamp,
            "source_file": "manual_input"
        }
        
        if self.send_message(message):
            logger.info(f"✅ Đã gửi tin tức: {news_id}")
        else:
            logger.error(f"❌ Không thể gửi tin tức")
        
        self.producer.flush()
    
    def close(self):
        """Đóng kết nối Kafka Producer"""
        if self.producer:
            self.producer.close()
            logger.info("🔌 Đã đóng kết nối Kafka Producer")


def main():
    """Hàm chính để chạy producer từ command line"""
    parser = argparse.ArgumentParser(
        description="Vietnamese Fake News Kafka Producer (3-class: SUPPORT/REFUTE/NEI)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ví dụ sử dụng:
  # Stream từ CSV file (format: Statement, Evidence, labels)
  python text_producer.py --data /path/to/holdout_1000_records.csv --delay 0.5
  
  # Stream 100 tin đầu tiên
  python text_producer.py --data /path/to/data.csv --limit 100 --shuffle
  
  # Stream liên tục trong 30 phút
  python text_producer.py --mode continuous --data /path/to/data.csv --duration 30
  
  # Gửi một tin tức đơn lẻ
  python text_producer.py --mode single --statement "Nội dung..." --evidence "Bằng chứng..."
        """
    )
    
    parser.add_argument("--broker", default=DEFAULT_KAFKA_BROKER, 
                        help=f"Địa chỉ Kafka broker (mặc định: {DEFAULT_KAFKA_BROKER})")
    parser.add_argument("--topic", default=DEFAULT_TOPIC, 
                        help=f"Kafka topic (mặc định: {DEFAULT_TOPIC})")
    parser.add_argument("--data", default=DEFAULT_DATA_PATH, 
                        help="Đường dẫn tới file CSV")
    parser.add_argument("--delay", type=float, default=0.5, 
                        help="Thời gian chờ giữa các message (giây, mặc định: 0.5)")
    parser.add_argument("--limit", type=int, default=None, 
                        help="Giới hạn số lượng tin tức gửi")
    parser.add_argument("--shuffle", action="store_true", 
                        help="Xáo trộn thứ tự tin tức")
    parser.add_argument("--mode", choices=['batch', 'continuous', 'single'], default='batch',
                        help="Chế độ stream: batch (một lần), continuous (liên tục), single (một tin)")
    parser.add_argument("--duration", type=int, default=30, 
                        help="Thời gian chạy cho chế độ continuous (phút, mặc định: 30)")
    parser.add_argument("--text", type=str, default=None, 
                        help="Nội dung tin tức cho chế độ single")
    parser.add_argument("--statement", type=str, default=None, 
                        help="Statement cho chế độ single")
    parser.add_argument("--evidence", type=str, default=None, 
                        help="Evidence cho chế độ single")
    
    args = parser.parse_args()
    
    # Tạo producer
    producer = FakeNewsProducer(args.broker, args.topic)
    
    try:
        if args.mode == 'batch':
            producer.stream_from_csv(
                csv_path=args.data,
                delay=args.delay,
                limit=args.limit,
                shuffle=args.shuffle
            )
        elif args.mode == 'continuous':
            producer.stream_continuous(
                csv_path=args.data,
                duration_minutes=args.duration,
                delay=args.delay
            )
        elif args.mode == 'single':
            if args.statement and args.evidence:
                producer.send_single_text(
                    text=None,
                    statement=args.statement,
                    evidence=args.evidence
                )
            elif args.text:
                producer.send_single_text(args.text)
            else:
                logger.error("❌ Chế độ 'single' yêu cầu --text hoặc (--statement + --evidence)")
                return
            
    except KeyboardInterrupt:
        logger.info("⚠️ Bị ngắt bởi người dùng (Ctrl+C)")
    except Exception as e:
        logger.error(f"❌ Lỗi: {e}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()

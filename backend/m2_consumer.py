"""
m2_consumer.py — M2 消费者（含死信队列容错 + 实时推理）
"""

import csv
import queue
import threading
import time
import logging
import os
import joblib
import pandas as pd
import warnings
import duckdb

warnings.filterwarnings("ignore")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("Consumer")

import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "../data")
DEAD_LETTER_FILE = os.path.join(DATA_DIR, "dead_letter.log")
write_lock = threading.Lock()


class M2Consumer(threading.Thread):
    def __init__(
        self,
        q,
        stop_event,
        consumer_id,
        model_artifact,
        output_file,
        process_delay=0.001,
    ):
        super().__init__()
        self.q = q
        self.stop_event = stop_event
        self.consumer_id = consumer_id
        self.pipeline = model_artifact["pipeline"]
        self.feature_names = model_artifact["feature_names"]
        self.cat_freq_map = model_artifact["category_freq_map"]
        self.global_mean = model_artifact["global_mean"]
        self.threshold = model_artifact.get("threshold", 0.6)
        self.output_file = output_file
        self.consumed_count = 0
        self.error_count = 0
        self.process_delay = process_delay

    def extract_features(self, event):
        cat_id = int(event["category_id"])
        cat_freq = self.cat_freq_map.get(cat_id, self.global_mean)

        # 解析模拟日志的 ISO 8601 时间戳
        from datetime import datetime

        ts_str = event.get("event_time", "")
        if ts_str:
            dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        else:
            # 兼容可能的 Unix 时间戳
            dt = datetime.fromtimestamp(float(event.get("timestamp", 0)))

        return pd.DataFrame(
            [{"category_freq": cat_freq, "hour": dt.hour, "dayofweek": dt.weekday()}]
        )[self.feature_names]

    def log_dead_letter(self, raw_event, error_msg):
        """将异常数据追加写入死信文件"""
        record = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "consumer_id": self.consumer_id,
            "raw_data": str(raw_event).replace("\n", " "),
            "error": str(error_msg).replace("\n", " "),
        }
        with open(DEAD_LETTER_FILE, "a", encoding="utf-8") as f:
            from json import dumps

            f.write(dumps(record, ensure_ascii=False) + "\n")

    def run(self):
        while not self.stop_event.is_set():
            try:
                event = self.q.get(timeout=0.5)
                # ========== 核心容错：try-except 全量捕获 ==========
                try:
                    features = self.extract_features(event)
                    prob = float(self.pipeline.predict_proba(features)[0][1])
                    label = 1 if prob > self.threshold else 0
                    event["predicted_label"] = label
                    event["buy_probability"] = prob
                    event["error"] = ""
                except Exception as e:
                    # 捕获所有推理异常，写入死信，不崩溃
                    self.error_count += 1
                    self.log_dead_letter(event, str(e))
                    logger.debug(f"[Consumer-{self.consumer_id}] 死信: {str(e)[:80]}")
                    event["predicted_label"] = -1
                    event["buy_probability"] = -1.0
                    event["error"] = str(e)
                # ==================================================
                from datetime import datetime
                try:
                    dt = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
                    event["timestamp"] = int(dt.timestamp())
                except Exception as e:
                    event["timestamp"] = int(time.time())

                with write_lock:
                    try:
                        conn = duckdb.connect(self.output_file)
                        insert_sql = """
                        INSERT INTO stream_behavior
                        (user_id, item_id, category_id, behavior_type, timestamp, predicted_label, buy_probability, error)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """
                        conn.execute(insert_sql, [
                            event["user_id"],
                            event["item_id"],
                            event["category_id"],
                            event["behavior_type"],
                            event["timestamp"],
                            event["predicted_label"],
                            event["buy_probability"],
                            event["error"]
                        ])
                    except Exception as e:
                        logger.error(f"[Consumer-{self.consumer_id}] DuckDB写入失败: {e}")
                        self.error_count += 1
                        self.log_dead_letter(event, f"DuckDB写入失败: {e}")
                    finally:
                        try:
                            conn.close()
                        except Exception:
                            pass
                self.consumed_count += 1
                self.q.task_done()
                time.sleep(self.process_delay)
            except queue.Empty:
                continue


# 初始化CSV文件，写入表头（仅文件不存在时执行）
def init_output_file(output_path):
    if not os.path.exists(output_path):
        import csv

        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=OUTPUT_COLUMNS)
            writer.writeheader()


# 初始化DuckDB数据表，不存在则创建
def init_duckdb_table(db_path):
    conn = duckdb.connect(db_path)
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS stream_behavior (
        user_id BIGINT,
        item_id BIGINT,
        category_id BIGINT,
        behavior_type VARCHAR,
        timestamp BIGINT,
        predicted_label INTEGER,
        buy_probability DOUBLE,
        error VARCHAR
    )
    """
    conn.execute(create_table_sql)
    conn.close()


OUTPUT_COLUMNS = [
    "user_id",
    "item_id",
    "category_id",
    "behavior_type",
    "timestamp",
    "predicted_label",
    "buy_probability",
    "error",
]
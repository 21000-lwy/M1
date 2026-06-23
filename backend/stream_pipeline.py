import queue
import threading
import time
import logging
import signal
import sys
import os
import random
import json
from datetime import datetime, timezone
from m2_consumer import M2Consumer, OUTPUT_COLUMNS

# -------------------------- 配置 --------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "../data")
OUTPUT_DUCKDB = os.path.join(DATA_DIR, "stream_analytics.db")
DEAD_LETTER_FILE = os.path.join(DATA_DIR, "dead_letter.log")

# 队列最大长度（背压控制）
# 生产者QPS范围
MIN_QPS = 5
MAX_QPS = 15
# 消费者数量
CONSUMER_NUM = 1
QUEUE_MAXSIZE = 2000

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [流式管道] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 全局停止事件
stop_event = threading.Event()
# 全局队列
stream_queue = queue.Queue(maxsize=QUEUE_MAXSIZE)


# -------------------------- 生产者线程类（复用原有生成逻辑） --------------------------
class StreamProducer(threading.Thread):
    def __init__(self, q, stop_event, min_qps=10, max_qps=30):
        super().__init__()
        self.q = q
        self.stop_event = stop_event
        self.min_qps = min_qps
        self.max_qps = max_qps
        self.total_generated = 0

        # 复用原有Zipf采样池逻辑
        # user_id 范围缩小，使 UV 有实际区分度（避免 total_pv == uv）
        self.user_id_range = (1, 2000)
        self.item_id_range = (1, 500000)
        self.category_id_range = (1, 10000)
        self.behavior_weights = {"pv": 0.80, "cart": 0.10, "fav": 0.05, "buy": 0.05}
        self.behaviors = list(self.behavior_weights.keys())
        self.probs = list(self.behavior_weights.values())

        # 预生成Zipf样本池
        import numpy as np

        np.random.seed(42)
        zipf_samples = np.random.zipf(1.5, 1000000)
        self.zipf_pool = [
            ((int(s) - 1) % self.item_id_range[1]) + 1 for s in zipf_samples
        ]
        self.zipf_idx = 0

    def _get_zipf_item(self):
        item = self.zipf_pool[self.zipf_idx % len(self.zipf_pool)]
        self.zipf_idx += 1
        return item

    def _generate_log(self):
        user_id = random.randint(*self.user_id_range)
        item_id = self._get_zipf_item()
        category_id = (item_id % self.category_id_range[1]) + 1
        behavior = random.choices(self.behaviors, weights=self.probs, k=1)[0]
        return {
            "event_time": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "user_id": user_id,
            "item_id": item_id,
            "category_id": category_id,
            "behavior_type": behavior,
            "session_id": str(random.randint(100000, 999999)),
        }

    def run(self):
        logger.info("流式生产者启动")
        while not self.stop_event.is_set():
            batch_size = random.randint(self.min_qps, self.max_qps)
            for _ in range(batch_size):
                if self.stop_event.is_set():
                    break
                log = self._generate_log()
                try:
                    self.q.put(log, timeout=1)
                    self.total_generated += 1
                except queue.Full:
                    # 队列满了触发背压，跳过本条
                    continue
            time.sleep(1)  # 每秒一批，控制QPS
        logger.info(f"生产者停止，累计生成 {self.total_generated} 条日志")


# -------------------------- Mock模型（先跑通链路，后续可替换真实模型） --------------------------
def build_mock_model():
    class MockPipeline:
        def predict_proba(self, df):
            # 模拟返回正负概率
            return [[0.7, 0.3]]

    return {
        "pipeline": MockPipeline(),
        "feature_names": ["category_freq", "hour", "dayofweek"],
        "category_freq_map": {},
        "global_mean": 0.5,
        "threshold": 0.5,
    }


# -------------------------- 优雅停止 --------------------------
def graceful_shutdown(signum=None, frame=None):
    logger.info("接收到停止信号，正在优雅关闭流式管道...")
    stop_event.set()
    # 等待所有线程结束
    for t in threading.enumerate():
        if t is not threading.main_thread():
            t.join(timeout=5)
    logger.info("流式管道已完全停止")
    sys.exit(0)


# -------------------------- 主入口 --------------------------
if __name__ == "__main__":
    # 注册信号
    signal.signal(signal.SIGINT, graceful_shutdown)
    signal.signal(signal.SIGTERM, graceful_shutdown)

    try:
        # 1. 确保数据目录存在
        os.makedirs(DATA_DIR, exist_ok=True)

        # 2. 初始化Mock模型
        model_artifact = build_mock_model()

        # 3. 初始化DuckDB数据表
        from m2_consumer import init_duckdb_table

        init_duckdb_table(OUTPUT_DUCKDB)

        # 4. 启动生产者
        producer = StreamProducer(stream_queue, stop_event, MIN_QPS, MAX_QPS)
        producer.daemon = True
        producer.start()

        # 5. 启动多个消费者
        consumers = []
        for i in range(CONSUMER_NUM):
            consumer = M2Consumer(
                q=stream_queue,
                stop_event=stop_event,
                consumer_id=i + 1,
                model_artifact=model_artifact,
                output_file=OUTPUT_DUCKDB,  # 替换为DuckDB路径
                process_delay=0.001,
            )
            consumer.daemon = True
            consumer.start()
            consumers.append(consumer)

        logger.info("全量流式管道已启动，按 Ctrl+C 停止")
        # 定时打印统计 + 消费者健康检查
        while True:
            time.sleep(5)
            consumed = sum(c.consumed_count for c in consumers)
            errors = sum(c.error_count for c in consumers)
            logger.info(
                f"运行统计：生产 {producer.total_generated} 条，消费 {consumed} 条，异常 {errors} 条"
            )
            # 检查消费者线程是否存活，若死亡则重启
            for i, c in enumerate(consumers):
                if not c.is_alive():
                    logger.warning(f"消费者 {i+1} 已停止，正在重启...")
                    new_consumer = M2Consumer(
                        q=stream_queue,
                        stop_event=stop_event,
                        consumer_id=i + 1,
                        model_artifact=model_artifact,
                        output_file=OUTPUT_DUCKDB,
                        process_delay=0.001,
                    )
                    new_consumer.daemon = True
                    new_consumer.start()
                    consumers[i] = new_consumer

    except Exception as e:
        logger.error(f"流式管道启动失败：{e}")
        graceful_shutdown()

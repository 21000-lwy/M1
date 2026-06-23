"""
电商行为日志流式模拟器 (Producer)
持续生成 JSON 格式日志并写入 streaming_logs.jsonl
"""

import json
import random
import time
import uuid
import logging
import signal
import sys
from datetime import datetime, timezone
from typing import Dict, List, Optional
import warnings
warnings.filterwarnings("ignore")
import numpy as np

# ==================== 配置常量 ====================
OUTPUT_FILE = "streaming_logs.jsonl"
MIN_QPS = 10
MAX_QPS = 50
STAT_INTERVAL = 5  # 每5秒输出一次统计

# 用户与商品模拟范围
USER_ID_RANGE = (1, 987994)          # 与 M1 UV 对齐
ITEM_ID_RANGE = (1, 500000)
CATEGORY_ID_RANGE = (1, 10000)

# 行为类型权重
BEHAVIOR_WEIGHTS = {
    "pv": 0.80,
    "cart": 0.10,
    "fav": 0.05,
    "buy": 0.05
}
BEHAVIORS = list(BEHAVIOR_WEIGHTS.keys())
BEHAVIOR_PROBS = list(BEHAVIOR_WEIGHTS.values())

# Zipf 分布参数（s>1 时头部集中效应明显，s越大越集中）
ZIPF_S = 1.5

# ==================== 全局状态 ====================
running = True
total_generated = 0
last_stat_time = time.time()
last_stat_count = 0

# 简单的用户上下文：记录每个用户最近是否有过 pv（用于增强业务逻辑）
# 为节省内存，仅保留最近 N 个用户的记录
user_has_pv: Dict[int, bool] = {}
USER_CACHE_SIZE = 100000

# 预生成一批 item_id 用于 Zipf 采样（提高效率）
# 使用 numpy.random.zipf 生成符合长尾分布的 item_id 池
np.random.seed(42)
# 生成一个足够大的样本池，每次随机从中取一个
ZIPF_POOL_SIZE = 1_000_000
_zipf_samples = np.random.zipf(ZIPF_S, ZIPF_POOL_SIZE)
# 将 Zipf 样本映射到 [1, ITEM_ID_RANGE[1]] 范围内
# 注意：zipf 产生的值 >=1，我们用 (sample - 1) % max_id + 1 来映射
MAX_ITEM = ITEM_ID_RANGE[1]
_zipf_pool = [((int(s) - 1) % MAX_ITEM) + 1 for s in _zipf_samples]
_zipf_idx = 0

# ==================== 日志配置 ====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("Producer")

# ==================== 辅助函数 ====================

def signal_handler(sig, frame):
    """处理 Ctrl+C 信号"""
    global running
    logger.info("接收到中断信号，正在优雅停止...")
    running = False

signal.signal(signal.SIGINT, signal_handler)

def get_zipf_item() -> int:
    """从预生成的 Zipf 池中获取一个 item_id（长尾分布）"""
    global _zipf_idx
    item = _zipf_pool[_zipf_idx % ZIPF_POOL_SIZE]
    _zipf_idx += 1
    return item

def get_random_user() -> int:
    """随机生成 user_id（均匀分布）"""
    return random.randint(*USER_ID_RANGE)

def get_category_from_item(item_id: int) -> int:
    """根据 item_id 派生 category_id，模拟类目与商品的关联"""
    # 简单映射：item_id 取模后偏移，使类目分布与商品有一定相关性
    return (item_id % CATEGORY_ID_RANGE[1]) + 1

def get_behavior() -> str:
    """按权重随机选择行为类型"""
    return random.choices(BEHAVIORS, weights=BEHAVIOR_PROBS, k=1)[0]

def generate_session_id() -> str:
    """生成 UUID 字符串作为 session_id"""
    return str(uuid.uuid4())

def get_iso_timestamp() -> str:
    """返回当前 UTC 时间的 ISO 8601 字符串"""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

def update_user_context(user_id: int, behavior: str):
    """维护用户最近是否有过 pv 的上下文"""
    global user_has_pv
    if behavior == "pv":
        user_has_pv[user_id] = True
    # 简单清理：若字典过大，随机删除一半（近似 LRU）
    if len(user_has_pv) > USER_CACHE_SIZE * 1.2:
        # 保留一半的 key
        keys = list(user_has_pv.keys())
        for k in keys[:len(keys)//2]:
            del user_has_pv[k]


def enforce_context(user_id: int, behavior: str) -> str:
    if behavior == "buy" and not user_has_pv.get(user_id, False):
        # 50% 概率改为 pv，50% 概率保留 buy
        if random.random() < 0.5:
            return "pv"
    return behavior


def generate_log_entry() -> Dict:
    """生成单条日志记录"""
    user_id = get_random_user()
    item_id = get_zipf_item()            # 使用 Zipf 分布生成爆款倾向
    category_id = get_category_from_item(item_id)
    behavior_raw = get_behavior()

    # 业务逻辑自洽修正
    behavior = enforce_context(user_id, behavior_raw)

    # 更新上下文
    update_user_context(user_id, behavior)

    return {
        "event_time": get_iso_timestamp(),
        "user_id": user_id,
        "item_id": item_id,
        "category_id": category_id,
        "behavior_type": behavior,
        "session_id": generate_session_id()
    }

def write_batch(file_handle, batch: List[Dict]):
    """将一批日志写入文件"""
    for entry in batch:
        file_handle.write(json.dumps(entry) + "\n")
    file_handle.flush()  # 确保数据立即落盘，便于 tail -f 观察

def print_statistics(current_total: int):
    """输出统计信息"""
    global last_stat_time, last_stat_count
    now = time.time()
    elapsed = now - last_stat_time
    if elapsed > 0:
        qps = (current_total - last_stat_count) / elapsed
        logger.info(f"累计生成: {current_total} 条 | 瞬时 QPS: {qps:.2f}")
    last_stat_time = now
    last_stat_count = current_total

# ==================== 主循环 ====================

def main():
    global running, total_generated, last_stat_time, last_stat_count

    logger.info(f"Producer 启动，输出文件: {OUTPUT_FILE}")
    logger.info(f"行为权重: {BEHAVIOR_WEIGHTS}")
    logger.info(f"Item ID 分布: Zipf (s={ZIPF_S})")
    logger.info("按 Ctrl+C 停止...")

    try:
        with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
            while running:
                # 随机确定本批生成的条数 (模拟 QPS 波动)
                batch_size = random.randint(MIN_QPS, MAX_QPS)
                batch = [generate_log_entry() for _ in range(batch_size)]
                write_batch(f, batch)
                total_generated += batch_size

                # 定期输出统计
                now = time.time()
                if now - last_stat_time >= STAT_INTERVAL:
                    print_statistics(total_generated)

                # 控制生成速率：每秒一批
                time.sleep(1.0)

    except KeyboardInterrupt:
        running = False
        logger.info("Producer 被用户中断")
    except Exception as e:
        logger.exception(f"发生未预期错误: {e}")
        sys.exit(1)
    finally:
        logger.info(f"Producer 停止，总共生成 {total_generated} 条日志")
        logger.info(f"数据已追加写入 {OUTPUT_FILE}")

if __name__ == "__main__":
    main()

# 大数据分析看板 (Big Data Analytics Dashboard)

## 项目概述

一个集**流式数据模拟 → 亿级 ETL 管道 → ML 推理 → 交互式可视化**于一体的电商行为分析系统。

- **后端**: FastAPI (Python) 提供 REST API 和静态文件服务
- **前端**: 原生 HTML/JS + ECharts 5，深色主题交互看板
- **数据处理**: Polars (惰性求值，亿级数据管道) + Pandas (小规模分析)
- **ML 推理**: 预训练 scikit-learn pipeline (joblib 加载)，含死信队列容错
- **数据模拟**: 基于 Zipf 分布的电商行为日志流式生成器

## 目录结构

```
final/
├── backend/
│   ├── server.py           # FastAPI 主服务 (API + 静态文件挂载)
│   ├── producer.py         # 电商行为日志流式模拟器
│   ├── m1_pipeline.py      # M1 亿级数据处理管道 (Polars ETL)
│   ├── m2_consumer.py      # M2 消费者 (ML 推理 + 死信队列)
│   └── run_m1_pipeline.py  # M1 Pipeline 命令行入口
├── frontend/
│   └── index.html          # 单页看板 (ECharts 多维交互联动)
├── data/
│   ├── batch_1000_features.csv      # LLM 增强数据 (含 sentiment/summary)
│   └── online_shopping_10_cats.csv  # 原始电商评论 (10+ MB)
├── venv/                   # Python 虚拟环境
└── .vscode/
    └── settings.json
```

## 技术栈

| 层级 | 技术 | 版本 |
|------|------|------|
| Web 框架 | FastAPI | 0.138.0 |
| 数据处理 (大规模) | Polars | 1.41.2 |
| 数据处理 (小规模) | Pandas | 3.0.3 |
| 数值计算 | NumPy | 2.5.0 |
| 数据验证 | Pydantic | 2.13.4 |
| 分析引擎 | DuckDB | 1.5.4 |
| 前端图表 | ECharts 5 | CDN |
| ML 序列化 | joblib | (需安装) |

## 子系统详解

### 1. Producer (`backend/producer.py`)

流式电商行为日志模拟器，持续生成 JSONL 格式日志。

- **行为类型权重**: pv(80%), cart(10%), fav(5%), buy(5%)
- **Item ID 分布**: Zipf (s=1.5)，模拟爆款长尾效应
- **QPS**: 10-50 条/秒，随机波动
- **业务逻辑自洽**: 无 pv 记录的用户 buy 行为有 50% 概率修正为 pv
- **输出**: `streaming_logs.jsonl` (追加写入)

```bash
python backend/producer.py
```

### 2. M1 Data Pipeline (`backend/m1_pipeline.py` + `backend/run_m1_pipeline.py`)

基于 Polars LazyFrame 的 ETL 管道，处理亿级行为日志。

**流程**: Extract → Transform → Load

| 阶段 | 步骤 | 说明 |
|------|------|------|
| Extract | 读取 Parquet | `pl.scan_parquet()` 惰性扫描 |
| Transform | 去重 | 按 `[user_id, item_id, behavior_type, timestamp]` 去重 |
| Transform | 会话识别 | 30 分钟超时窗口，`cum_sum` 生成 session_id |
| Transform | 转化漏斗 | pv → fav/cart → buy 多级转化率 |
| Transform | 异常检测 | 高频点击 (>50次/分钟) + 24小时活跃 |
| Load | 过滤 & 写入 | 剔除异常用户，输出 Parquet |

**运行**:

```bash
# 默认配置
python backend/run_m1_pipeline.py

# 自定义参数
python backend/run_m1_pipeline.py \
    --input /path/to/data/ \
    --output result.parquet \
    --session-timeout 3600 \
    --click-threshold 100 \
    --log-level DEBUG
```

**环境变量**: `M1_INPUT_PATH`, `M1_OUTPUT_PATH`, `M1_SESSION_TIMEOUT`, `M1_CLICK_THRESHOLD`, `M1_LOG_LEVEL`

### 3. M2 Consumer (`backend/m2_consumer.py`)

多线程消费者，从队列读取事件 → 特征提取 → ML 推理 → 写入 CSV。

- **容错机制**: try-except 全量捕获，异常数据写入 `dead_letter.log`，不崩溃
- **模型输入**: 预训练 scikit-learn pipeline (joblib 加载)，需包含 `pipeline`, `feature_names`, `category_freq_map`, `global_mean`, `threshold`
- **特征**: `category_freq` (类目频率) + `hour` + `dayofweek`
- **输出列**: user_id, item_id, category_id, behavior_type, timestamp, predicted_label, buy_probability, error

### 4. FastAPI Server (`backend/server.py`)

提供 5 个 API 端点 + 静态前端文件服务。

| 端点 | 方法 | 说明 |
|------|------|------|
| `/api/health` | GET | 健康检查 |
| `/api/category-distribution` | GET | 品类样本数量分布 (?sentiment=正面) |
| `/api/sentiment-overview` | GET | 各品类情感分布 (?cat=洗发水) |
| `/api/reviews` | GET | 评论列表，支持正则搜索 (?query=^差) 和 brush ids |
| `/api/scatter-data` | GET | 散点图数据 (x=字数, y=情感等级) |

**数据源优先级**: `batch_1000_features.csv` (LLM增强) → `online_shopping_10_cats.csv` (回退)

```bash
# 启动服务 (默认端口 8000)
python backend/server.py
# 或
uvicorn backend.server:app --reload
```

### 5. Frontend (`frontend/index.html`)

单页 ECharts 看板，深色主题，四维交互联动：

- **品类柱状图** → 点击柱子筛选品类
- **情感堆叠柱状图** → 点击色块筛选情感
- **散点图** → brush 矩形/多边形框选，联动评论列表
- **搜索框** → 正则搜索评论 (400ms 防抖)
- **全局状态机**: `dashboardState` 统一管理所有筛选条件

## 虚拟环境

```bash
# 激活
venv\Scripts\activate

# 当前已安装关键包
fastapi==0.138.0
polars==1.41.2
pandas==3.0.3
numpy==2.5.0
duckdb==1.5.4
pydantic==2.13.4
```

## 缺失依赖

`m2_consumer.py` 需要但未安装的包：

```bash
pip install joblib scikit-learn
```

## 开发约定

- **日志**: 统一使用 `logging` 模块，格式 `%(asctime)s | %(levelname)-8s | %(message)s`
- **中文注释**: 代码注释和文档字符串使用中文
- **类型注解**: M1 Pipeline 使用 dataclass 配置 + 类型注解；其他模块使用简单类型
- **错误处理**: M1 使用自定义 `PipelineError` 异常；M2 使用死信队列模式
- **数据格式**: 输入 Parquet (M1)，输出 Parquet/CSV/JSONL
- **前端状态**: 全局 `dashboardState` 对象作为唯一真相源，避免 props drilling
# 大数据分析看板 — 电商行为实时分析系统

## 1. 项目简介与特色

本项目是一款基于 **轻量级高性能数据栈 + 大语言模型 API** 的高校课程实验交付项目，完整实现了从**流式数据模拟 → 亿级 ETL 管道 → ML 推理 → 交互式可视化**的电商行为分析全链路。

### 核心技术特色

- **千万级脱敏日志极速 ETL** — 基于 Polars LazyFrame 惰性求值，支持亿级 Parquet 数据的去重、会话识别、转化漏斗与异常检测
- **流式背压管道与 ML/LLM 实时特征预测** — 生产者-消费者多线程模型，Zipf 分布模拟爆款长尾效应，Mock/真实模型双模式推理，死信队列容错
- **高并发大模型调用容错设计** — try-except 全量捕获 + 死信日志落盘，消费者线程健康检查与自动重启，DuckDB 读写锁退避重试
- **前后端解耦的动态可视化看板** — FastAPI 提供 REST API + 静态文件服务，ECharts 5 深色主题看板，品类/情感/散点图/评论四维交互联动

---

## 2. 系统架构与数据流拓扑

```mermaid
flowchart LR
    subgraph 数据模拟层
        A[StreamProducer<br/>Zipf 分布日志生成器]
    end

    subgraph 流式处理层
        B[queue.Queue<br/>背压队列]
        C[M2Consumer<br/>特征提取 + ML 推理]
        D[dead_letter.log<br/>死信队列]
    end

    subgraph 存储层
        E[(DuckDB<br/>stream_analytics.db)]
        F[(CSV / Parquet<br/>离线评论数据)]
    end

    subgraph API 层
        G[FastAPI Server<br/>REST API]
    end

    subgraph 前端层
        H[ECharts 5<br/>交互式看板]
    end

    subgraph 离线 ETL 管道
        I[M1 Pipeline<br/>Polars LazyFrame]
        J[Parquet<br/>清洗后数据]
    end

    A -->|每秒 10-50 条| B
    B -->|消费| C
    C -->|写入| E
    C -->|异常数据| D
    E -->|只读查询| G
    F -->|Pandas 加载| G
    G -->|JSON API| H
    I -->|读取| J
```

---

## 3. 快速开始与部署指南

### 3.1 环境要求

- Python 3.12+
- Windows / macOS / Linux

### 3.2 创建虚拟环境并安装依赖

```bash
# 进入项目根目录
cd d:\users\Python_Envs\final

# 创建虚拟环境
python -m venv venv

# 激活虚拟环境
# Windows:
venv\Scripts\activate
# macOS / Linux:
# source venv/bin/activate

# 安装依赖
pip install -r requirements.txt
```

### 3.3 一键启动

```bash
# 激活虚拟环境后，在项目根目录执行：
python backend/run_app.py
```

启动后会自动完成以下操作：

1. **环境自检** — 检查前端文件、数据目录、端口占用
2. **启动 FastAPI 后端** — 监听 `http://127.0.0.1:8000`
3. **启动流式数据管道** — 开始生产 + 消费电商行为日志
4. **自动打开浏览器** — 加载交互式看板

### 3.4 手动启动（分步）

```bash
# 1. 启动 FastAPI 服务
uvicorn backend.server:app --reload --host 127.0.0.1 --port 8000

# 2. 另开终端，启动流式管道
python backend/stream_pipeline.py

# 3. 访问看板
# 浏览器打开 http://127.0.0.1:8000
```

### 3.5 运行 M1 离线 ETL 管道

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

---

## 4. 配置说明

### 4.1 大模型 API Key（可选）

如需启用 LLM 增强功能，在 `backend/.env` 文件中配置：

```env
SILICONFLOW_API_KEY=sk-your-api-key-here
```

未配置时，系统自动降级为规则模式，不影响核心功能运行。

### 4.2 更改监听端口

修改 `backend/run_app.py` 中的常量：

```python
FASTAPI_HOST = "127.0.0.1"
FASTAPI_PORT = 8000  # 改为你需要的端口
```

### 4.3 流式管道参数

| 环境变量 | 对应参数 | 默认值 | 说明 |
|---|---|---|---|
| `M1_INPUT_PATH` | `--input` | — | M1 输入 Parquet 路径 |
| `M1_OUTPUT_PATH` | `--output` | `m1_final_clean.parquet` | M1 输出 Parquet 路径 |
| `M1_SESSION_TIMEOUT` | `--session-timeout` | `1800` | 会话超时（秒） |
| `M1_CLICK_THRESHOLD` | `--click-threshold` | `50` | 高频点击阈值（次/分钟） |
| `M1_LOG_LEVEL` | `--log-level` | `INFO` | 日志级别 |

流式管道参数在 `backend/stream_pipeline.py` 顶部直接修改：

```python
MIN_QPS = 5          # 最低每秒生产条数
MAX_QPS = 15         # 最高每秒生产条数
CONSUMER_NUM = 1     # 消费者线程数
QUEUE_MAXSIZE = 2000 # 背压队列最大长度
```

---

## 5. 项目目录树说明

```
final/
├── README.md                          # 项目文档（本文件）
├── requirements.txt                   # Python 依赖清单
│
├── backend/                           # 后端服务与数据处理
│   ├── server.py                      # FastAPI 主服务（API + 静态文件挂载）
│   ├── stream_pipeline.py             # 流式数据生产+消费管道（主入口）
│   ├── producer.py                    # 电商行为日志流式模拟器（独立运行版）
│   ├── m2_consumer.py                 # M2 消费者（ML 推理 + 死信队列 + DuckDB 写入）
│   ├── m1_pipeline.py                 # M1 亿级 ETL 管道（Polars LazyFrame）
│   ├── run_m1_pipeline.py             # M1 Pipeline 命令行入口
│   ├── run_app.py                     # 一键启动脚本（环境自检 + 启动服务 + 打开浏览器）
│   └── .env                           # 环境变量配置（API Key 等）
│
├── frontend/
│   └── index.html                     # 单页看板（ECharts 5 深色主题，四维交互联动）
│
├── data/                              # 数据目录（自动生成）
│   ├── batch_1000_features.csv        # LLM 增强离线评论数据
│   ├── online_shopping_10_cats.csv    # 原始电商评论数据（降级兜底）
│   ├── stream_analytics.db            # DuckDB 流式行为数据库（运行时生成）
│   └── dead_letter.log                # 死信队列日志（异常数据记录）
│
└── venv/                              # Python 虚拟环境（本地，不提交）
```

### 关键文件说明

| 文件 | 说明 |
|---|---|
| `backend/run_app.py` | **一键启动入口**，自动完成环境检查、服务启动、浏览器打开 |
| `backend/stream_pipeline.py` | **流式管道核心**，生产者每秒生成 10-50 条 Zipf 分布日志，消费者实时推理并写入 DuckDB |
| `backend/server.py` | **API 服务**，提供 5 个流式接口 + 5 个离线评论接口，DuckDB 只读查询带退避重试 |
| `backend/m2_consumer.py` | **消费者模块**，特征提取 → Mock/真实模型推理 → 死信队列容错 → DuckDB 写入 |
| `frontend/index.html` | **前端看板**，ECharts 5 品类柱状图、情感堆叠图、散点图 brush 联动、正则搜索 |
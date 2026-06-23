from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import pandas as pd
import os
import duckdb
import logging
import time
from dotenv import load_dotenv
load_dotenv()

# -------------------------- 日志配置 --------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [后端服务] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# -------------------------- 初始化FastAPI应用 --------------------------
app = FastAPI(title="大数据分析看板 API")

# 跨域配置
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# -------------------------- 路径配置（强制绝对路径，彻底规避解析异常） --------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "data"))
DUCKDB_PATH = os.path.join(DATA_DIR, "stream_analytics.db")
FEATURES_PATH = os.path.join(DATA_DIR, "batch_1000_features.csv")
RAW_PATH = os.path.join(DATA_DIR, "online_shopping_10_cats.csv")
FRONTEND_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "frontend"))

# -------------------------- 系统状态检测（任务4要求） --------------------------
# 1. 检测大模型API Key
llm_active = False
llm_reason = "正常"
api_key = os.environ.get("SILICONFLOW_API_KEY", "")
if not api_key:
    llm_reason = "API_KEY_MISSING"
    logger.warning(
        "⚠️  未检测到 SILICONFLOW_API_KEY 环境变量，大模型功能已降级为规则模式"
    )
else:
    llm_active = True
    logger.info("✅ 大模型API Key已配置，LLM功能正常启用")

# -------------------------- DuckDB配置（动态连接，无全局状态） --------------------------
DUCKDB_PATH = os.path.join(DATA_DIR, "stream_analytics.db")


# 通用DuckDB只读查询函数，内置重试+退避，解决写入短时锁冲突
def duckdb_query(sql, fetch_type="one"):
    if not os.path.exists(DUCKDB_PATH):
        return None, "数据库文件不存在"

    max_retry = 5
    for i in range(max_retry):
        try:
            conn = duckdb.connect(DUCKDB_PATH, read_only=True)
            try:
                result = conn.execute(sql)
                if fetch_type == "one":
                    return result.fetchone(), None
                elif fetch_type == "df":
                    return result.fetchdf(), None
                else:
                    return result.fetchall(), None
            finally:
                conn.close()
        except Exception as e:
            if i < max_retry - 1:
                time.sleep(0.2 * (i + 1))  # 退避：0.2s, 0.4s, 0.6s, 0.8s
                continue
            return None, str(e)


# 3. 加载离线评论数据（保留原有功能，降级兜底）
if os.path.exists(FEATURES_PATH):
    df = pd.read_csv(FEATURES_PATH)
    logger.info(f"✅ 已加载 LLM 增强离线评论数据: {len(df)} 条")
else:
    df = pd.read_csv(RAW_PATH)
    df["sentiment"] = df["label"].map({1: "正面", 0: "负面"})
    logger.warning(f"⚠️  已加载原始评论数据(降级模式): {len(df)} 条")


# -------------------------- 系统状态接口（任务4：前端状态透传） --------------------------
@app.get("/api/system-status")
def get_system_status():
    # 动态检测DuckDB可用性
    db_available = False
    db_msg = "未检测到数据库文件"
    if os.path.exists(DUCKDB_PATH):
        test_res, test_err = duckdb_query("SELECT 1")
        db_available = test_res is not None
        db_msg = "正常" if db_available else f"连接失败: {test_err}"

    return {
        "llm_active": llm_active,
        "llm_reason": llm_reason,
        "duckdb_available": db_available,
        "stream_data_enabled": db_available,
        "message": db_msg,
    }


# -------------------------- 健康检查接口 --------------------------
@app.get("/api/health")
def health_check():
    return {"status": "ok", "message": "服务运行正常"}


# ==================================================
# 以下为：流式行为数据接口（基于DuckDB只读查询）
# ==================================================


# 接口1：行为类型分布统计
@app.get("/api/behavior-distribution")
def get_behavior_distribution():
    sql = """
    SELECT behavior_type, COUNT(*) AS count
    FROM stream_behavior
    GROUP BY behavior_type
    ORDER BY count DESC
    """
    res_df, err = duckdb_query(sql, fetch_type="df")
    if err:
        return {"code": 503, "message": f"流式数据暂不可用: {err}", "data": []}

    return {
        "categories": res_df["behavior_type"].tolist(),
        "counts": res_df["count"].tolist(),
    }


# 接口2：Top10 热门品类（按访问量）
@app.get("/api/top-categories")
def get_top_categories(limit: int = 10):
    sql = f"""
    SELECT category_id, COUNT(*) AS pv,
           SUM(CASE WHEN behavior_type = 'buy' THEN 1 ELSE 0 END) AS buy_count
    FROM stream_behavior
    GROUP BY category_id
    ORDER BY pv DESC
    LIMIT {limit}
    """
    res_df, err = duckdb_query(sql, fetch_type="df")
    if err:
        return {"code": 503, "message": f"流式数据暂不可用: {err}", "data": []}

    return {"data": res_df.to_dict(orient="records")}


# 接口3：实时数据总览
@app.get("/api/stream-overview")
def get_stream_overview():
    sql = """
    SELECT
        COUNT(*) AS total_pv,
        COUNT(DISTINCT user_id) AS uv,
        SUM(CASE WHEN behavior_type = 'buy' THEN 1 ELSE 0 END) AS total_order,
        AVG(buy_probability) AS avg_buy_prob
    FROM stream_behavior
    """
    res, err = duckdb_query(sql)
    if err:
        return {"code": 503, "message": f"流式数据暂不可用: {err}", "data": {}}

    return {
        "total_pv": res[0],
        "uv": res[1],
        "total_order": res[2],
        "avg_buy_prob": round(float(res[3]), 4),
    }


# ==================================================
# 以下为：原有离线评论数据接口（保留不动，兼容前端）
# ==================================================


@app.get("/api/category-distribution")
def get_category_distribution(sentiment: str = None):
    filtered = df if sentiment is None else df[df["sentiment"] == sentiment]
    stats = filtered["cat"].value_counts()
    return {"categories": stats.index.tolist(), "counts": stats.values.tolist()}


@app.get("/api/sentiment-overview")
def get_sentiment_overview(cat: str = None):
    filtered = df if cat is None else df[df["cat"] == cat]
    pivot = filtered.groupby(["cat", "sentiment"]).size().unstack(fill_value=0)
    result = []
    for cat_name in pivot.index:
        result.append(
            {
                "category": cat_name,
                **{col: int(pivot.loc[cat_name][col]) for col in pivot.columns},
            }
        )
    return {"data": result}


@app.get("/api/reviews")
def get_reviews(
    cat: str = None,
    sentiment: str = None,
    query: str = None,
    ids: str = None,
    limit: int = 20,
):
    filtered = df
    if ids is not None:
        id_list = [int(i) for i in ids.split(",") if i.strip()]
        filtered = filtered.loc[filtered.index.isin(id_list)]
    if cat is not None:
        filtered = filtered[filtered["cat"] == cat]
    if sentiment is not None:
        filtered = filtered[filtered["sentiment"] == sentiment]
    if query:
        valid_reviews = filtered[filtered["review"].notna()]
        try:
            mask = valid_reviews["review"].str.contains(query, case=False, regex=True)
            filtered = valid_reviews[mask]
        except Exception:
            mask = valid_reviews["review"].str.contains(query, case=False, regex=False)
            filtered = valid_reviews[mask]
    records = filtered.head(limit).to_dict(orient="records")
    return {"total": len(filtered), "data": records}


@app.get("/api/scatter-data")
def get_scatter_data(cat: str = None, sentiment: str = None):
    filtered = df
    if cat is not None:
        filtered = filtered[filtered["cat"] == cat]
    if sentiment is not None:
        filtered = filtered[filtered["sentiment"] == sentiment]
    sentiment_to_y = {"负面": 0, "中性": 1, "正面": 2}
    sentiment_levels = ["负面", "中性", "正面"]
    points = []
    for idx, row in filtered.iterrows():
        review_text = row["review"] if pd.notna(row["review"]) else ""
        s = row["sentiment"]
        x = len(review_text)
        y = sentiment_to_y.get(s, 1)
        points.append(
            {
                "id": int(idx),
                "cat": row["cat"],
                "sentiment": s,
                "review": review_text,
                "x": x,
                "y": y,
            }
        )
    return {"data": points, "sentiment_levels": sentiment_levels}


# -------------------------- 静态文件挂载（放在所有路由最后） --------------------------
app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")

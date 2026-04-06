"""
M1 Data Pipeline - 亿级数据处理管道
使用 Polars 进行高效数据处理，包含去重、会话识别、转化漏斗分析、异常检测等功能。
"""

import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import polars as pl

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 时间转换常量
SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 3600
SECONDS_PER_DAY = 86400


@dataclass
class PipelineConfig:
    """Pipeline 配置"""

    # 数据路径
    input_parquet_path: str = r"D:/users/Python_Envs/week02/clean_data_partitioned/"
    output_parquet_path: str = "m1_final_clean.parquet"

    # 去重配置
    unique_subset: list[str] = field(
        default_factory=lambda: ["user_id", "item_id", "behavior_type", "timestamp"]
    )

    # 会话识别配置
    session_timeout_seconds: int = 1800  # 30分钟

    # 异常检测配置
    high_frequency_click_threshold: int = 50  # 每分钟点击阈值
    full_day_hours: int = 24  # 24小时活跃检测

    # 引擎配置
    collect_engine: str = "streaming"


class PipelineError(Exception):
    """Pipeline 自定义异常"""

    pass


class M1DataPipeline:
    """
    M1 数据处理管道类

    流程:
        1. extract()   - 读取 parquet 数据
        2. transform() - 去重、会话识别、转化分析、异常检测
        3. load()      - 输出清洗后的数据
    """

    def __init__(self, config: Optional[PipelineConfig] = None):
        self.config = config or PipelineConfig()
        self.df_raw: Optional[pl.LazyFrame] = None
        self.df_unique: Optional[pl.LazyFrame] = None
        self.df_with_session: Optional[pl.LazyFrame] = None
        self.suspicious_users: Optional[pl.LazyFrame] = None
        self.final_df: Optional[pl.DataFrame] = None
        self.metrics: dict[str, Any] = {}

        logger.info("M1DataPipeline 初始化完成")
        logger.info(f"输入路径: {self.config.input_parquet_path}")
        logger.info(f"输出路径: {self.config.output_parquet_path}")

    # ==================== EXTRACT 阶段 ====================

    def extract(self) -> pl.LazyFrame:
        """
        从 parquet 文件读取数据

        Returns:
            pl.LazyFrame: 原始数据的 LazyFrame
        Raises:
            PipelineError: 当文件不存在或读取失败时
        """
        logger.info("=" * 60)
        logger.info("EXTRACT 阶段开始")
        logger.info("=" * 60)
        try:
            input_path = Path(self.config.input_parquet_path)
            if not input_path.exists():
                raise PipelineError(f"输入路径不存在: {self.config.input_parquet_path}")

            logger.info(f"正在读取 parquet 数据...")
            start_time = time.time()

            self.df_raw = pl.scan_parquet(self.config.input_parquet_path)

            # 获取数据基本信息
            row_count = self.df_raw.select(pl.len()).collect().item()
            schema = self.df_raw.collect_schema()

            self.metrics["raw_row_count"] = row_count
            self.metrics["raw_columns"] = list(schema.keys())

            elapsed = time.time() - start_time
            logger.info(
                f"数据读取完成 | 行数: {row_count:,} | "
                f"列数: {len(schema)} | 耗时: {elapsed:.2f}秒"
            )
            logger.info(f"数据 Schema: {schema}")

            return self.df_raw

        except PipelineError:
            raise
        except Exception as e:
            raise PipelineError(f"EXTRACT 阶段失败: {e}") from e

    # ==================== TRANSFORM 阶段 ====================

    def transform(self) -> pl.LazyFrame:
        """
        执行所有数据转换操作

        Returns:
            pl.LazyFrame: 去重后的数据

        Raises:
            PipelineError: 当转换失败时
        """
        logger.info("=" * 60)
        logger.info("TRANSFORM 阶段开始")
        logger.info("=" * 60)

        try:
            # Step 1: 数据去重
            self._deduplicate()

            # Step 2: 会话识别
            self._session_identification()

            # Step 3: 转化漏斗分析
            self._conversion_funnel_analysis()

            # Step 4: 异常检测
            self._anomaly_detection()

            return self.df_unique

        except PipelineError:
            raise
        except Exception as e:
            raise PipelineError(f"TRANSFORM 阶段失败: {e}") from e

    def _deduplicate(self) -> None:
        """
        数据去重
        优化: 使用 pl.collect_all 合并去重前后的 count 操作，
        减少一次全表扫描。
        """
        logger.info("-" * 40)
        logger.info("步骤 1: 数据去重")

        try:
            start_time = time.time()

            self.df_unique = self.df_raw.unique(
                subset=self.config.unique_subset, keep="first"
            )

            # 优化: 合并两次 count 为一次 collect_all
            lf_before = self.df_raw.select(pl.len().alias("count_before"))
            lf_after = self.df_unique.select(pl.len().alias("count_after"))
            result = pl.collect_all([lf_before, lf_after])

            total_before = result[0].item()
            total_after = result[1].item()
            removed = total_before - total_after

            self.metrics["dedup_before"] = total_before
            self.metrics["dedup_after"] = total_after
            self.metrics["dedup_removed"] = removed

            elapsed = time.time() - start_time
            logger.info(f"去重完成 | 去除重复行数: {removed:,} | 耗时: {elapsed:.2f}秒")

        except Exception as e:
            raise PipelineError(f"数据去重失败: {e}") from e

    def _session_identification(self) -> None:
        """会话识别 - 基于时间窗口划分用户会话"""
        logger.info("-" * 40)
        logger.info("步骤 2: 会话识别")

        try:
            start_time = time.time()

            # 按用户和时间排序
            df_sorted = self.df_unique.sort(["user_id", "timestamp"])

            # 计算相邻行为的时间差
            df_with_diff = (
                df_sorted.with_columns(
                    pl.col("timestamp").shift(1).over("user_id").alias("prev_timestamp")
                )
                .with_columns(
                    (pl.col("timestamp") - pl.col("prev_timestamp")).alias("time_diff")
                )
                .with_columns(
                    # 新会话标记：时间差 > 阈值 或 第一条记录
                    (pl.col("time_diff") > self.config.session_timeout_seconds)
                    .fill_null(True)
                    .alias("new_session")
                )
            )

            # 生成会话ID，并赋值给 self.df_unique 以便后续步骤使用
            self.df_unique = df_with_diff.with_columns(
                pl.col("new_session").cum_sum().over("user_id").alias("session_id")
            )

            elapsed = time.time() - start_time
            self.metrics["session_identification_time"] = elapsed
            logger.info(f"会话识别完成 | 耗时: {elapsed:.2f}秒")

        except Exception as e:
            raise PipelineError(f"会话识别失败: {e}") from e

    def _conversion_funnel_analysis(self) -> None:
        """多级转化漏斗分析"""
        logger.info("-" * 40)
        logger.info("步骤 3: 转化漏斗分析")

        try:
            start_time = time.time()

            # 按用户聚合，判断各阶段行为
            user_funnel = self.df_unique.group_by("user_id").agg(
                [
                    (pl.col("behavior_type") == "pv").any().alias("has_pv"),
                    (pl.col("behavior_type").is_in(["fav", "cart"]))
                    .any()
                    .alias("has_fav_or_cart"),
                    (pl.col("behavior_type") == "buy").any().alias("has_buy"),
                ]
            )

            funnel_df = user_funnel.collect(engine=self.config.collect_engine)

            # 统计各阶段用户数
            pv_users = funnel_df.filter(pl.col("has_pv")).height
            fav_cart_users = funnel_df.filter(pl.col("has_fav_or_cart")).height
            buy_users = funnel_df.filter(pl.col("has_buy")).height

            # 计算转化率
            pv_to_fav_cart = (fav_cart_users / pv_users * 100) if pv_users else 0
            fav_cart_to_buy = (buy_users / fav_cart_users * 100) if fav_cart_users else 0
            overall = (buy_users / pv_users * 100) if pv_users else 0

            self.metrics["funnel"] = {
                "pv_users": pv_users,
                "fav_cart_users": fav_cart_users,
                "buy_users": buy_users,
                "pv_to_fav_cart_rate": round(pv_to_fav_cart, 2),
                "fav_cart_to_buy_rate": round(fav_cart_to_buy, 2),
                "overall_conversion_rate": round(overall, 2),
            }

            elapsed = time.time() - start_time
            logger.info(f"浏览用户数: {pv_users:,}")
            logger.info(f"收藏/加购用户数: {fav_cart_users:,}")
            logger.info(f"购买用户数: {buy_users:,}")
            logger.info(f"浏览→收藏/加购 转化率: {pv_to_fav_cart:.2f}%")
            logger.info(f"收藏/加购→购买 转化率: {fav_cart_to_buy:.2f}%")
            logger.info(f"浏览→购买 整体转化率: {overall:.2f}%")
            logger.info(f"转化漏斗分析完成 | 耗时: {elapsed:.2f}秒")

        except Exception as e:
            raise PipelineError(f"转化漏斗分析失败: {e}") from e

    def _anomaly_detection(self) -> None:
        """异常账号检测 - 高频点击 + 24小时活跃"""
        logger.info("-" * 40)
        logger.info("步骤 4: 异常账号检测")

        try:
            start_time = time.time()

            # 检测 1: 高频点击异常
            suspicious_high_freq = self._detect_high_frequency_clicks()

            # 检测 2: 24小时不间断活跃异常
            suspicious_full_day = self._detect_full_day_activity()

            # 合并两类异常用户 (去重)
            self.suspicious_users = pl.concat(
                [suspicious_high_freq, suspicious_full_day]
            ).unique()

            # 统计异常用户信息
            suspicious_count = (
                self.df_unique.join(self.suspicious_users, on="user_id", how="semi")
                .select(pl.len())
                .collect(engine=self.config.collect_engine)
                .item()
            )

            total_count = (
                self.df_unique.select(pl.len())
                .collect(engine=self.config.collect_engine)
                .item()
            )

            suspicious_user_count = self.suspicious_users.select(
                pl.len()
            ).collect().item()

            self.metrics["anomaly"] = {
                "high_frequency_users": suspicious_high_freq.select(
                    pl.len()
                ).collect().item(),
                "full_day_users": suspicious_full_day.select(
                    pl.len()
                ).collect().item(),
                "total_suspicious_users": suspicious_user_count,
                "suspicious_requests": suspicious_count,
                "suspicious_ratio": (
                    round(suspicious_count / total_count * 100, 2)
                    if total_count
                    else 0
                ),
            }

            elapsed = time.time() - start_time
            logger.info(
                f"高频点击异常用户数: "
                f"{self.metrics['anomaly']['high_frequency_users']:,}"
            )
            logger.info(
                f"24小时活跃异常用户数: "
                f"{self.metrics['anomaly']['full_day_users']:,}"
            )
            logger.info(f"总异常用户数: {suspicious_user_count:,}")
            logger.info(f"异常用户请求数: {suspicious_count:,}")
            logger.info(
                f"占总请求比例: {self.metrics['anomaly']['suspicious_ratio']:.2f}%"
            )
            logger.info(f"异常检测完成 | 耗时: {elapsed:.2f}秒")

        except Exception as e:
            raise PipelineError(f"异常账号检测失败: {e}") from e

    def _detect_high_frequency_clicks(self) -> pl.LazyFrame:
        """检测高频点击异常账号"""
        logger.info("  -> 检测高频点击异常...")

        # 将时间戳转换为分钟
        df_minute = self.df_unique.with_columns(
            (pl.col("timestamp") // SECONDS_PER_MINUTE).alias("timestamp_min")
        )

        # 按用户和分钟统计点击次数
        user_min_click = df_minute.group_by(["user_id", "timestamp_min"]).agg(
            pl.len().alias("click_count")
        )

        # 找出每个用户的最大每分钟点击次数
        user_peak = user_min_click.group_by("user_id").agg(
            pl.max("click_count").alias("peak_clicks_per_min")
        )

        # 筛选出峰值超过阈值的用户
        return user_peak.filter(
            pl.col("peak_clicks_per_min")
            > self.config.high_frequency_click_threshold
        ).select("user_id")

    def _detect_full_day_activity(self) -> pl.LazyFrame:
        """检测24小时不间断活跃异常账号"""
        logger.info("  -> 检测24小时活跃异常...")

        # 提取小时（0-23）
        df_hour = self.df_unique.with_columns(
            (
                pl.col("timestamp") % SECONDS_PER_DAY // SECONDS_PER_HOUR
            ).alias("hour_of_day")
        )

        # 按用户和小时聚合，去重小时
        user_hours = df_hour.group_by("user_id").agg(
            pl.col("hour_of_day").unique().alias("active_hours")
        )

        # 筛选出覆盖全部24小时的用户
        return user_hours.filter(
            pl.col("active_hours").list.len() == self.config.full_day_hours
        ).select("user_id")

    # ==================== LOAD 阶段 ====================

    def load(self) -> pl.DataFrame:
        """
        将处理后的数据写入输出文件

        Returns:
            pl.DataFrame: 最终清洗后的数据

        Raises:
            PipelineError: 当写入失败时
        """
        logger.info("=" * 60)
        logger.info("LOAD 阶段开始")
        logger.info("=" * 60)

        try:
            start_time = time.time()

            # 过滤异常用户
            logger.info("正在过滤异常用户...")
            self.final_df = self.df_unique.join(
                self.suspicious_users, on="user_id", how="anti"
            ).collect(engine=self.config.collect_engine)

            # 写入 parquet 文件
            logger.info(f"正在写入: {self.config.output_parquet_path}")
            self.final_df.write_parquet(self.config.output_parquet_path)

            # 获取文件信息
            row_count = self.final_df.height
            file_size = os.path.getsize(self.config.output_parquet_path) / (
                1024 * 1024
            )

            self.metrics["output"] = {
                "row_count": row_count,
                "file_size_mb": round(file_size, 2),
                "output_path": self.config.output_parquet_path,
            }

            elapsed = time.time() - start_time
            logger.info(
                f"数据写入完成 | 行数: {row_count:,} | "
                f"文件大小: {file_size:.2f} MB | 耗时: {elapsed:.2f}秒"
            )

            return self.final_df

        except PipelineError:
            raise
        except Exception as e:
            raise PipelineError(f"LOAD 阶段失败: {e}") from e

    # ==================== 主入口 ====================

    def run(self) -> dict[str, Any]:
        """
        执行完整的 Pipeline 流程

        Returns:
            dict[str, Any]: 处理过程中的所有指标数据

        Raises:
            PipelineError: 当任何阶段失败时
        """
        total_start = time.time()

        logger.info("#" * 60)
        logger.info("# M1 Data Pipeline 开始执行")
        logger.info("#" * 60)

        try:
            # EXTRACT
            self.extract()

            # TRANSFORM
            self.transform()

            # LOAD
            self.load()

            total_elapsed = time.time() - total_start
            self.metrics["total_elapsed_seconds"] = round(total_elapsed, 2)

            logger.info("#" * 60)
            logger.info("# Pipeline 执行完成!")
            logger.info(f"# 总耗时: {total_elapsed:.2f}秒")
            logger.info("#" * 60)

            self._print_summary()

            return self.metrics

        except PipelineError:
            logger.error("Pipeline 执行失败!")
            raise
        except Exception as e:
            logger.error(f"Pipeline 执行过程中发生未知错误: {e}")
            raise PipelineError(f"Pipeline 执行失败: {e}") from e

    def _print_summary(self) -> None:
        """打印 Pipeline 执行摘要"""
        logger.info("")
        logger.info("=" * 60)
        logger.info("Pipeline 执行摘要")
        logger.info("=" * 60)

        logger.info(
            f"原始数据行数: {self.metrics.get('raw_row_count', 'N/A'):,}"
        )
        logger.info(
            f"去重后行数: {self.metrics.get('dedup_after', 'N/A'):,}"
        )
        logger.info(
            f"去除重复行数: {self.metrics.get('dedup_removed', 'N/A'):,}"
        )

        funnel = self.metrics.get("funnel", {})
        if funnel:
            logger.info(f"浏览用户数: {funnel.get('pv_users', 'N/A'):,}")
            logger.info(f"购买用户数: {funnel.get('buy_users', 'N/A'):,}")
            logger.info(
                f"整体转化率: {funnel.get('overall_conversion_rate', 'N/A')}%"
            )

        anomaly = self.metrics.get("anomaly", {})
        if anomaly:
            logger.info(
                f"异常用户数: "
                f"{anomaly.get('total_suspicious_users', 'N/A'):,}"
            )

        output = self.metrics.get("output", {})
        if output:
            logger.info(f"输出文件: {output.get('output_path', 'N/A')}")
            logger.info(f"输出行数: {output.get('row_count', 'N/A'):,}")
            logger.info(f"输出大小: {output.get('file_size_mb', 'N/A')} MB")

        logger.info(
            f"总耗时: {self.metrics.get('total_elapsed_seconds', 'N/A')}秒"
        )
        logger.info("=" * 60)

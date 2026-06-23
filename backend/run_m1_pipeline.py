"""
M1 Data Pipeline - 主入口文件
一键运行完整的数据处理流程

用法:
    python run_m1_pipeline.py

环境变量配置 (可选):
    M1_INPUT_PATH      - 输入 parquet 路径
    M1_OUTPUT_PATH     - 输出 parquet 路径
    M1_SESSION_TIMEOUT - 会话超时时间 (秒)
    M1_LOG_LEVEL       - 日志级别 (DEBUG/INFO/WARNING/ERROR)
"""

import argparse
import logging
import os
import sys
import traceback

from m1_pipeline import M1DataPipeline, PipelineConfig, PipelineError

# 配置日志
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description="M1 Data Pipeline - 亿级数据处理",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
    python run_m1_pipeline.py
    python run_m1_pipeline.py --input /path/to/data/ --output result.parquet
    python run_m1_pipeline.py --session-timeout 3600 --log-level DEBUG
        """,
    )

    parser.add_argument(
        "--input",
        type=str,
        default=os.environ.get("M1_INPUT_PATH"),
        help="输入 parquet 文件路径或目录",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=os.environ.get("M1_OUTPUT_PATH", "m1_final_clean.parquet"),
        help="输出 parquet 文件路径",
    )
    parser.add_argument(
        "--session-timeout",
        type=int,
        default=int(os.environ.get("M1_SESSION_TIMEOUT", 1800)),
        help="会话超时时间 (秒, 默认 1800)",
    )
    parser.add_argument(
        "--click-threshold",
        type=int,
        default=int(os.environ.get("M1_CLICK_THRESHOLD", 50)),
        help="高频点击检测阈值 (次/分钟, 默认 50)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default=os.environ.get("M1_LOG_LEVEL", "INFO"),
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="日志级别",
    )

    return parser.parse_args()


def setup_logging(log_level: str) -> None:
    """配置日志级别"""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,  # 覆盖已有配置
    )


def main() -> int:
    """
    主函数

    Returns:
        int: 退出码 (0=成功, 1=失败)
    """
    args = parse_args()
    setup_logging(args.log_level)

    logger.info("=" * 70)
    logger.info(" M1 Data Pipeline v1.0")
    logger.info(" 使用 Polars 处理亿级数据")
    logger.info("=" * 70)

    try:
        # 1. 构建配置
        config = PipelineConfig(
            input_parquet_path=args.input,
            output_parquet_path=args.output,
            session_timeout_seconds=args.session_timeout,
            high_frequency_click_threshold=args.click_threshold,
        )

        # 2. 创建 Pipeline 实例
        pipeline = M1DataPipeline(config)

        # 3. 执行 Pipeline
        metrics = pipeline.run()

        logger.info("")
        logger.info("Pipeline 执行成功!")
        return 0

    except PipelineError as e:
        logger.error(f"Pipeline 执行失败: {e}")
        logger.debug(traceback.format_exc())
        return 1

    except KeyboardInterrupt:
        logger.warning("用户中断执行 (Ctrl+C)")
        return 1

    except Exception as e:
        logger.error(f"发生未知错误: {e}")
        logger.debug(traceback.format_exc())
        return 1


if __name__ == "__main__":
    sys.exit(main())

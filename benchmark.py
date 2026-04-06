"""
基准测试脚本：对比优化前后的 M1 Pipeline 执行时间
"""

import time
import sys
from m1_pipeline import M1DataPipeline, PipelineConfig


def run_benchmark(config: PipelineConfig, label: str):
    print(f"\n{'='*60}")
    print(f"开始运行: {label}")
    print(f"{'='*60}")

    pipeline = M1DataPipeline(config)
    start = time.time()
    try:
        pipeline.run()
        elapsed = time.time() - start
        print(f"\n✅ {label} 完成 | 总耗时: {elapsed:.2f} 秒")
        return elapsed
    except Exception as e:
        print(f"❌ {label} 失败: {e}")
        return None


if __name__ == "__main__":
    config = PipelineConfig(
        input_parquet_path="D:/users/Python_Envs/week02/clean_data_partitioned",
        output_parquet_path="benchmark_output.parquet",
    )
    run_benchmark(config, "优化后版本")

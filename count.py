import polars as pl

df = pl.read_parquet("m1_final_clean.parquet")

total_sessions_v2 = (
    df.group_by("user_id")
    .agg(pl.col("session_id").n_unique())
    .select(pl.sum("session_id"))
    .item()
)
print(f"会话总数（方法2）: {total_sessions_v2}")


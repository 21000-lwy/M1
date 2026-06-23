import subprocess
import time
import socket
import webbrowser
import os
import sys
import logging
import signal

# -------------------------- 配置常量 --------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FRONTEND_DIR = os.path.join(BASE_DIR, "../frontend")
FRONTEND_INDEX = os.path.join(FRONTEND_DIR, "index.html")
DATA_DIR = os.path.join(BASE_DIR, "../data")
DUCKDB_PATH = os.path.join(DATA_DIR, "stream_analytics.db")

FASTAPI_HOST = "127.0.0.1"
FASTAPI_PORT = 8000
FASTAPI_URL = f"http://{FASTAPI_HOST}:{FASTAPI_PORT}"

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [启动器] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 全局子进程列表，用于统一终止
sub_processes = []


# -------------------------- 功能1：环境自检 --------------------------
def check_environment():
    logger.info("开始环境自检...")

    # 1. 检查前端文件
    if not os.path.exists(FRONTEND_INDEX):
        logger.error(f"前端页面不存在: {FRONTEND_INDEX}，请检查目录结构")
        sys.exit(1)
    logger.info("✅ 前端页面文件正常")

    # 2. 检查数据目录
    if not os.path.isdir(DATA_DIR):
        logger.warning(f"数据目录不存在，自动创建: {DATA_DIR}")
        os.makedirs(DATA_DIR, exist_ok=True)
    logger.info("✅ 数据目录正常")

    # 3. 检查端口占用
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(1)
            result = s.connect_ex((FASTAPI_HOST, FASTAPI_PORT))
            if result == 0:
                logger.error(
                    f"端口 {FASTAPI_PORT} 已被占用，请先关闭占用端口的程序后重试"
                )
                sys.exit(1)
    except Exception as e:
        logger.error(f"端口检测失败: {e}")
        sys.exit(1)
    logger.info(f"✅ 端口 {FASTAPI_PORT} 可用")

    logger.info("🎉 环境自检全部通过")
    return True


# -------------------------- 功能2：启动FastAPI后端服务 --------------------------
def start_fastapi():
    logger.info("正在启动 FastAPI 后端服务...")
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "server:app",
            "--host",
            FASTAPI_HOST,
            "--port",
            str(FASTAPI_PORT),
        ],
        cwd=BASE_DIR,
    )
    sub_processes.append(process)
    return process


# -------------------------- 功能3：启动流式数据管道 --------------------------
def start_stream_pipeline():
    logger.info("正在启动流式数据生产+消费管道...")
    process = subprocess.Popen([sys.executable, "stream_pipeline.py"], cwd=BASE_DIR)
    sub_processes.append(process)
    return process


# -------------------------- 功能4：检测服务就绪 + 自动打开浏览器 --------------------------
def wait_for_service_and_open_browser(max_wait_seconds: int = 30):
    logger.info("等待后端服务就绪...")
    for i in range(max_wait_seconds):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(1)
                if s.connect_ex((FASTAPI_HOST, FASTAPI_PORT)) == 0:
                    logger.info("✅ 后端服务启动成功！")
                    webbrowser.open(FASTAPI_URL)
                    logger.info(f"已自动打开浏览器访问: {FASTAPI_URL}")
                    return True
        except Exception:
            pass
        time.sleep(1)

    logger.error("后端服务启动超时，请检查报错信息")
    return False


# -------------------------- 功能5：优雅终止所有子进程 --------------------------
def graceful_shutdown(signum=None, frame=None):
    logger.info("\n接收到终止信号，正在优雅关闭所有服务...")
    for idx, process in enumerate(sub_processes):
        try:
            if process.poll() is None:  # 进程还在运行
                process.terminate()
                process.wait(timeout=5)
                logger.info(f"✅ 进程 {idx+1} (PID: {process.pid}) 已正常关闭")
        except Exception as e:
            logger.warning(f"强制杀死进程 {idx+1} (PID: {process.pid}): {e}")
            process.kill()

    logger.info("🎉 所有服务已关闭，端口已释放")
    sys.exit(0)


# -------------------------- 主入口 --------------------------
if __name__ == "__main__":
    # 注册中断信号处理
    signal.signal(signal.SIGINT, graceful_shutdown)
    signal.signal(signal.SIGTERM, graceful_shutdown)

    try:
        # 1. 环境自检
        check_environment()

        # 2. 启动后端服务
        start_fastapi()

        # 3. 启动流式管道
        start_stream_pipeline()

        # 4. 等待服务就绪并打开浏览器
        wait_for_service_and_open_browser()

        # 5. 保持主进程运行
        logger.info("\n========================================")
        logger.info("  全链路系统已启动，运行中...")
        logger.info("  前端看板: http://127.0.0.1:8000")
        logger.info("  按 Ctrl+C 停止所有服务")
        logger.info("========================================\n")

        while True:
            time.sleep(1)

    except Exception as e:
        logger.error(f"启动脚本运行异常: {e}")
        graceful_shutdown()

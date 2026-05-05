#!/usr/bin/env python3
"""
ERA5 VIWF (Vertical Integral of Water Vapour Flux) 数据并行下载脚本

下载变量:
- Vertical integral of eastward water vapour flux (viwve)
- Vertical integral of northward water vapour flux (viwvn)

时间范围: 1940-2025 (逐月平均)
输出目录: D:\\mydata\\Climate\\VIWF (Windows) 或自定义路径

注意事项:
1. 需要先安装 cdsapi: pip install cdsapi
2. 需要配置 ~/.cdsapirc 文件，包含 CDS API key
3. 为避免 VPN 流量耗尽，设置了 NO_PROXY 环境变量
4. 采用分年并行下载策略，控制并发数避免触发限制
"""

import os
import sys
import time
import logging
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

# 尝试导入 cdsapi
try:
    import cdsapi
except ImportError:
    print("错误: 未安装 cdsapi 库")
    print("请运行: pip install cdsapi")
    sys.exit(1)

# ==================== 配置区域 ====================

# 输出目录 (请根据实际情况修改)
# Windows 示例:
OUTPUT_DIR = r"D:\mydata\Climate\VIWF"
# Linux/Mac 示例:
# OUTPUT_DIR = "/home/username/mydata/Climate/VIWF"

# 时间范围
START_YEAR = 1940
END_YEAR = 2025

# ERA5 数据集名称
DATASET_NAME = "reanalysis-era5-single-levels-month-means"

# 下载变量
VARIABLES = {
    "viwve": "Vertical integral of eastward water vapour flux",
    "viwvn": "Vertical integral of northward water vapour flux"
}

# 并行控制
MAX_WORKERS = 8  # 最大并发进程数，建议不超过 10

# 重试配置
MAX_RETRIES = 3
RETRY_DELAY = 60  # 秒

# ==================== 日志配置 ====================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('era5_viwf_download.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def setup_environment():
    """
    设置环境变量以绕过代理
    """
    # 设置 NO_PROXY 以避免流量经过 VPN
    # CDS 服务器地址
    no_proxy_hosts = [
        "cds.climate.copernicus.eu",
        "ads.atmosphere.copernicus.eu",
        "localhost",
        "127.0.0.1"
    ]
    
    current_no_proxy = os.environ.get('NO_PROXY', '')
    if current_no_proxy:
        os.environ['NO_PROXY'] = f"{current_no_proxy},{','.join(no_proxy_hosts)}"
    else:
        os.environ['NO_PROXY'] = ','.join(no_proxy_hosts)
    
    # 如果使用了 http_proxy/https_proxy，确保它们不影响本地连接
    logger.info(f"NO_PROXY 设置为: {os.environ['NO_PROXY']}")
    
    # 创建输出目录
    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    logger.info(f"输出目录已创建/确认: {OUTPUT_DIR}")


def download_year_data(year):
    """
    下载指定年份的两个变量的月度平均数据
    
    参数:
        year: 年份 (int)
    
    返回:
        tuple: (year, success, message)
    """
    for var_code, var_name in VARIABLES.items():
        result = download_single_variable(year, var_code, var_name)
        if not result[1]:  # 如果失败
            return result
    
    return (year, True, f"成功下载 {year} 年的所有变量")


def download_single_variable(year, var_code, var_name):
    """
    下载单个变量的年度数据
    
    参数:
        year: 年份
        var_code: 变量代码 (viwve 或 viwvn)
        var_name: 变量名称
    
    返回:
        tuple: (year, success, message)
    """
    output_file = Path(OUTPUT_DIR) / f"era5_{var_code}_monthly_{year}.nc"
    
    # 检查文件是否已存在
    if output_file.exists():
        logger.info(f"文件已存在，跳过: {output_file.name}")
        return (year, True, f"文件已存在: {output_file.name}")
    
    # 构建下载请求
    request_params = {
        'product_type': 'monthly_averaged_reanalysis',
        'variable': var_code,
        'year': str(year),
        'month': [f'{m:02d}' for m in range(1, 13)],
        'time': '00:00',
        'format': 'netcdf',
        'dataset_short_name': DATASET_NAME
    }
    
    for attempt in range(MAX_RETRIES):
        try:
            logger.info(f"[{var_code}] 开始下载 {year} 年数据 (尝试 {attempt + 1}/{MAX_RETRIES})")
            
            # 初始化 CDS API 客户端
            # 注意：这里会读取 ~/.cdsapirc 配置文件
            client = cdsapi.Client()
            
            # 提交下载请求
            result = client.retrieve(
                DATASET_NAME,
                request_params
            )
            
            # 下载文件
            result.download(str(output_file))
            
            logger.info(f"[{var_code}] 成功下载 {year} 年 -> {output_file.name}")
            return (year, True, f"成功下载 {year} 年")
            
        except Exception as e:
            error_msg = str(e)
            logger.error(f"[{var_code}] 下载 {year} 年失败 (尝试 {attempt + 1}/{MAX_RETRIES}): {error_msg}")
            
            # 判断是否为速率限制错误
            if 'rate limit' in error_msg.lower() or 'queue' in error_msg.lower():
                wait_time = RETRY_DELAY * (attempt + 1) * 2
                logger.warning(f"触发速率限制，等待 {wait_time} 秒后重试...")
                time.sleep(wait_time)
            elif attempt < MAX_RETRIES - 1:
                wait_time = RETRY_DELAY * (attempt + 1)
                logger.warning(f"等待 {wait_time} 秒后重试...")
                time.sleep(wait_time)
            else:
                return (year, False, f"下载失败: {error_msg}")
    
    return (year, False, "达到最大重试次数")


def main():
    """
    主函数：并行下载所有年份的数据
    """
    logger.info("=" * 60)
    logger.info("ERA5 VIWF 数据下载任务开始")
    logger.info("=" * 60)
    
    # 设置环境
    setup_environment()
    
    # 检查 CDS API 配置
    cdsapirc_path = Path.home() / '.cdsapirc'
    if not cdsapirc_path.exists():
        logger.error(f"未找到 CDS API 配置文件: {cdsapirc_path}")
        logger.error("请先配置 ~/.cdsapirc 文件，格式如下:")
        logger.error("""
url: https://cds.climate.copernicus.eu/api/v2
key: 你的 UID:你的 API_KEY
""")
        sys.exit(1)
    
    logger.info(f"CDS API 配置文件已找到: {cdsapirc_path}")
    
    # 生成年份列表
    years = list(range(START_YEAR, END_YEAR + 1))
    total_years = len(years)
    
    logger.info(f"时间范围: {START_YEAR} - {END_YEAR} (共 {total_years} 年)")
    logger.info(f"变量: {list(VARIABLES.keys())}")
    logger.info(f"最大并发数: {MAX_WORKERS}")
    logger.info(f"输出目录: {OUTPUT_DIR}")
    logger.info("-" * 60)
    
    # 记录开始时间
    start_time = datetime.now()
    
    # 并行下载
    success_count = 0
    failed_years = []
    
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # 提交所有任务
        future_to_year = {
            executor.submit(download_year_data, year): year 
            for year in years
        }
        
        # 处理完成的任务
        for i, future in enumerate(as_completed(future_to_year), 1):
            year = future_to_year[future]
            try:
                year_result, success, message = future.result()
                if success:
                    success_count += 1
                    logger.info(f"[进度 {i}/{total_years}] {message}")
                else:
                    failed_years.append(year)
                    logger.error(f"[进度 {i}/{total_years}] {message}")
            except Exception as e:
                failed_years.append(year)
                logger.error(f"[进度 {i}/{total_years}] 年份 {year} 处理异常: {str(e)}")
    
    # 统计结果
    end_time = datetime.now()
    duration = end_time - start_time
    
    logger.info("=" * 60)
    logger.info("下载任务完成")
    logger.info(f"总耗时: {duration}")
    logger.info(f"成功: {success_count}/{total_years} 年")
    
    if failed_years:
        logger.warning(f"失败的年份: {failed_years}")
        logger.info("可以重新运行此脚本，已下载的文件会被自动跳过")
    else:
        logger.info("所有年份下载成功!")
    
    logger.info("=" * 60)
    
    return 0 if not failed_years else 1


if __name__ == "__main__":
    sys.exit(main())

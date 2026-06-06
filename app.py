"""
基金数据代理服务 — AKShare + DailyFund + Flask
==============================================

用途：为桌面悬浮窗（Electron / fund_widget）和移动端（Expo / fund_app）
提供统一、高性能的基金数据 HTTP API。

数据来源：
  - AKShare: 东方财富行业板块行情（ak.stock_board_industry_name_em / ak.stock_board_industry_spot_em）
  - DailyFund: 天天基金实时估值（fundgz.1234567.com.cn）
  - 东方财富: 历史净值（api.fund.eastmoney.com）

启动方式：
    pip install flask akshare # 首次
    python app.py
    → 监听 0.0.0.0:5000

接口：
    GET /health                       — 健康检查
    GET /sectors                      — 行业板块行情（AKShare）
    GET /sectors?force=mock           — 强制静态模拟数据
    GET /sectors/list                 — 板块代码/名称列表
    GET /funds/quote?codes=161725,000311,160632
                                      — 批量基金实时估值（天天基金）
    GET /funds/history/<code>?days=30 — 单只基金历史净值
"""

import time
import random
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import Flask, jsonify, request

# ======================== 配置 ========================

CACHE_TTL_SECTORS = 60        # 板块数据缓存60秒（数据量小、时效性要求低）
CACHE_TTL_FUNDS = 15          # 基金估值缓存15秒（实时性要求高）

# ======================== 日志 ========================
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("fund-proxy")

# ======================== 数据缓存 ========================
_sectors_cache = {"data": None, "ts": 0}
_funds_quote_cache = {}  # {code: {data, ts}}
_START_TIME = time.time()

# ======================== 板块数据：AKShare ========================

def _fetch_sectors_from_akshare():
    """使用 AKShare 获取东方财富行业板块行情（无需 pytdx，纯 HTTP，稳定）。"""
    try:
        import akshare as ak

        # ak.stock_board_industry_name_em() 返回东方财富一级行业板块行情
        # 字段: 排名,板块名称,板块代码,最新价,涨跌额,涨跌幅,总市值,换手率,上涨家数,下跌家数,领涨股票,领涨股票-涨跌幅
        df = ak.stock_board_industry_name_em()
        if df is None or len(df) == 0:
            raise ValueError("AKShare returned empty DataFrame")

        results = []
        for _, row in df.iterrows():
            try:
                name = str(row.get("板块名称", ""))
                if not name:
                    continue
                code = str(row.get("板块代码", ""))
                change_pct = float(row.get("涨跌幅", 0) or 0)
                leading = str(row.get("领涨股票", "") or "")

                results.append({
                    "code": code,
                    "name": name,
                    "change": round(change_pct, 2),
                    "leadingStock": leading,
                })
            except (ValueError, TypeError):
                continue

        # 按涨跌幅降序
        results.sort(key=lambda x: -x["change"])
        logger.info(f"[AKShare] 获取到 {len(results)} 个行业板块行情")
        return results[:60]

    except ImportError:
        logger.warning("AKShare 未安装，运行 pip install akshare 以启用真实板块数据")
        return None
    except Exception as e:
        logger.warning(f"AKShare 获取板块数据失败: {e}")
        return None


def _get_cached_sectors():
    now = time.time()
    if _sectors_cache["data"] is not None and (now - _sectors_cache["ts"]) < CACHE_TTL_SECTORS:
        return _sectors_cache["data"]

    data = _fetch_sectors_from_akshare()
    if data:
        _sectors_cache["data"] = data
        _sectors_cache["ts"] = now
    return data


# ======================== 板块静态模拟数据（AKShare 不可用时的 fallback） ========================

_MOCK_SECTORS = [
    {"code": "BK0001", "name": "半导体", "change": 2.35, "leadingStock": "中芯国际"},
    {"code": "BK0002", "name": "白酒", "change": -1.20, "leadingStock": "贵州茅台"},
    {"code": "BK0003", "name": "新能源车", "change": 3.81, "leadingStock": "比亚迪"},
    {"code": "BK0004", "name": "人工智能", "change": 4.12, "leadingStock": "科大讯飞"},
    {"code": "BK0005", "name": "光伏", "change": -0.87, "leadingStock": "隆基绿能"},
    {"code": "BK0006", "name": "锂电池", "change": 1.56, "leadingStock": "宁德时代"},
    {"code": "BK0007", "name": "银行", "change": 0.32, "leadingStock": "招商银行"},
    {"code": "BK0008", "name": "证券", "change": 1.08, "leadingStock": "中信证券"},
    {"code": "BK0009", "name": "保险", "change": -0.45, "leadingStock": "中国平安"},
    {"code": "BK0010", "name": "房地产开发", "change": 0.78, "leadingStock": "万科A"},
    {"code": "BK0011", "name": "医疗器械", "change": 1.92, "leadingStock": "迈瑞医疗"},
    {"code": "BK0012", "name": "中药", "change": 0.55, "leadingStock": "片仔癀"},
    {"code": "BK0013", "name": "创新药", "change": 2.14, "leadingStock": "恒瑞医药"},
    {"code": "BK0014", "name": "军工", "change": 1.37, "leadingStock": "中航沈飞"},
    {"code": "BK0015", "name": "航空运输", "change": -1.52, "leadingStock": "中国国航"},
    {"code": "BK0016", "name": "电力", "change": 0.18, "leadingStock": "长江电力"},
    {"code": "BK0017", "name": "煤炭", "change": -2.33, "leadingStock": "中国神华"},
    {"code": "BK0018", "name": "有色金属", "change": 1.74, "leadingStock": "紫金矿业"},
    {"code": "BK0019", "name": "钢铁", "change": -0.62, "leadingStock": "宝钢股份"},
    {"code": "BK0020", "name": "化工", "change": 0.41, "leadingStock": "万华化学"},
    {"code": "BK0021", "name": "汽车零部件", "change": 2.08, "leadingStock": "福耀玻璃"},
    {"code": "BK0022", "name": "消费电子", "change": 3.15, "leadingStock": "立讯精密"},
    {"code": "BK0023", "name": "通信设备", "change": 1.88, "leadingStock": "中兴通讯"},
    {"code": "BK0024", "name": "软件服务", "change": 2.67, "leadingStock": "用友网络"},
    {"code": "BK0025", "name": "食品饮料", "change": -0.94, "leadingStock": "伊利股份"},
    {"code": "BK0026", "name": "家电", "change": 0.63, "leadingStock": "美的集团"},
    {"code": "BK0027", "name": "农业", "change": -1.15, "leadingStock": "牧原股份"},
    {"code": "BK0028", "name": "环保", "change": 0.29, "leadingStock": "伟明环保"},
    {"code": "BK0029", "name": "游戏", "change": 5.20, "leadingStock": "三七互娱"},
    {"code": "BK0030", "name": "数字货币", "change": 3.44, "leadingStock": "四方精创"},
]


def get_sectors_with_fallback():
    """获取行业板块数据：优先 AKShare 真实数据，失败则返回模拟数据。"""
    real = _get_cached_sectors()
    if real and len(real) > 0:
        return real

    logger.info("AKShare 不可用，使用模拟数据")
    result = []
    for item in _MOCK_SECTORS:
        perturb = random.uniform(-0.3, 0.3)
        result.append({
            **item,
            "change": round(item["change"] + perturb, 2),
        })
    return result


# ======================== 基金数据：天天基金 + 东方财富 ========================

def _fetch_single_fund_quote(code):
    """从天天基金获取单只基金实时估值。"""
    import urllib.request
    import re
    import json

    url = f"https://fundgz.1234567.com.cn/js/{code}.js?_={int(time.time() * 1000)}"
    try:
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "*/*",
            "Referer": "https://fund.eastmoney.com/",
        })
        with urllib.request.urlopen(req, timeout=5) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        text = re.sub(r'^jsonpgz\((.*)\);?\s*$', r'\1', text, flags=re.DOTALL)
        data = json.loads(text)
        return {
            "code": data.get("fundcode", code),
            "name": data.get("name", ""),
            "nav": float(data.get("dwjz", 0) or 0),
            "estimatedNav": float(data.get("gsz", 0) or 0),
            "estimatedChange": float(data.get("gszzl", 0) or 0),
            "updateTime": data.get("gztime", ""),
        }
    except Exception as e:
        logger.warning(f"获取基金 {code} 估值失败: {e}")
        return None


def _fetch_fund_history(code, days=30):
    """从东方财富获取基金历史净值。"""
    import urllib.request
    import json
    from datetime import datetime, timedelta

    end_date = datetime.now()
    start_date = end_date - timedelta(days=days)
    end_str = end_date.strftime("%Y-%m-%d")
    start_str = start_date.strftime("%Y-%m-%d")

    url = (
        f"https://api.fund.eastmoney.com/f10/lsjz"
        f"?fundCode={code}&pageIndex=1&pageSize={days + 5}"
        f"&startDate={start_str}&endDate={end_str}&_={int(time.time() * 1000)}"
    )
    try:
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://fund.eastmoney.com/",
        })
        with urllib.request.urlopen(req, timeout=8) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        data = json.loads(text)
        if data and data.get("Data") and data["Data"].get("LSJZList"):
            items = data["Data"]["LSJZList"]
            return [
                {
                    "date": item["FSRQ"],
                    "nav": float(item["DWJZ"]),
                    "accNav": float(item["LJJZ"]),
                    "changePct": float(item.get("JZZZL", 0) or 0),
                }
                for item in items
            ][::-1]  # 按日期升序
        return None
    except Exception as e:
        logger.warning(f"获取基金 {code} 历史净值失败: {e}")
        return None


def batch_fetch_funds(codes):
    """并行获取多只基金估值（线程池并发）。"""
    results = []

    # 先检查缓存
    now = time.time()
    uncached = []
    for code in codes:
        cached = _funds_quote_cache.get(code)
        if cached and (now - cached["ts"]) < CACHE_TTL_FUNDS:
            results.append(cached["data"])
        else:
            uncached.append(code)

    if not uncached:
        return results

    # 并发拉取未缓存基金
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(_fetch_single_fund_quote, code): code for code in uncached}
        for future in as_completed(futures, timeout=15):
            code = futures[future]
            try:
                data = future.result(timeout=8)
                if data:
                    _funds_quote_cache[code] = {"data": data, "ts": time.time()}
                    results.append(data)
            except Exception as e:
                logger.warning(f"并行获取基金 {code} 超时或失败: {e}")

    return results


# ======================== Flask 应用 ========================

app = Flask(__name__)


# ── 安装日志 ──
_install_log = []

try:
    import akshare as ak
    _install_log.append("akshare: OK")
except ImportError as e:
    _install_log.append(f"akshare: FAILED ({e})")

try:
    import urllib.request
    _install_log.append("urllib: OK")
except ImportError as e:
    _install_log.append(f"urllib: FAILED ({e})")

# ── 健康检查 ──
@app.route("/health")
def health():
    akshare_ok = "akshare" in globals() or "akshare" in dir()
    try:
        import akshare
        akshare_ok = True
    except ImportError:
        akshare_ok = False
    return jsonify({
        "status": "ok",
        "service": "fund-proxy",
        "akshare_installed": akshare_ok,
        "install_log": _install_log,
        "python_modules": [m.split(":")[0] for m in _install_log],
    })


# ── 行业板块 ──
@app.route("/sectors")
def sectors_endpoint():
    """
    获取行业板块行情。
    Query params:
        ?force=mock  → 强制使用模拟数据
    """
    force = request.args.get("force", "").lower()
    if force == "mock":
        result = [
            {**item, "change": round(item["change"] + random.uniform(-0.3, 0.3), 2)}
            for item in _MOCK_SECTORS
        ]
    else:
        result = get_sectors_with_fallback()
    return jsonify(result)


@app.route("/sectors/list")
def sectors_list():
    """板块静态代码列表"""
    return jsonify([
        {"code": s["code"], "name": s["name"]}
        for s in _MOCK_SECTORS
    ])


# ── 基金批量估值 ──
@app.route("/funds/quote")
def funds_quote():
    """
    批量获取基金实时估值。
    用法: GET /funds/quote?codes=161725,000311,160632
    返回: [{code, name, nav, estimatedNav, estimatedChange, updateTime}, ...]
    """
    codes_str = request.args.get("codes", "")
    if not codes_str:
        return jsonify({"error": "请提供 codes 参数，例如 ?codes=161725,000311"}), 400

    codes = [c.strip() for c in codes_str.split(",") if c.strip()]
    if len(codes) > 20:
        return jsonify({"error": "单次最多查询20只基金"}), 400

    results = batch_fetch_funds(codes)
    return jsonify(results)


# ── 基金历史净值 ──
@app.route("/funds/history/<code>")
def funds_history(code):
    """
    获取单只基金历史净值。
    用法: GET /funds/history/161725?days=30
    """
    days_str = request.args.get("days", "30")
    try:
        days = min(int(days_str), 365)  # 最多一年
    except ValueError:
        days = 30

    data = _fetch_fund_history(code, days)
    if data:
        return jsonify(data)
    return jsonify({"error": "获取历史净值失败"}), 502


# ── 基金批量历史净值 ──
@app.route("/funds/history/batch")
def funds_history_batch():
    """
    批量获取基金历史净值（用于首页 sparkline/AI分析）。
    用法: GET /funds/history/batch?codes=161725,000311&days=14
    """
    codes_str = request.args.get("codes", "")
    if not codes_str:
        return jsonify({"error": "请提供 codes 参数"}), 400

    codes = [c.strip() for c in codes_str.split(",") if c.strip()]
    if len(codes) > 20:
        return jsonify({"error": "单次最多查询20只基金"}), 400

    days_str = request.args.get("days", "14")
    try:
        days = min(int(days_str), 365)
    except ValueError:
        days = 14

    results = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(_fetch_fund_history, code, days): code for code in codes}
        for future in as_completed(futures, timeout=30):
            code = futures[future]
            try:
                data = future.result(timeout=10)
                if data:
                    results[code] = data
            except Exception as e:
                logger.warning(f"批量历史净值 {code} 失败: {e}")

    return jsonify(results)


# ── 大盘指数（新浪代理） ──
@app.route("/indices")
def indices_endpoint():
    """
    获取大盘指数行情（通过 Render 服务器代理新浪接口，避免客户端CORS问题）。
    返回: [{code, name, value, change, changeAmount}, ...]
    """
    import urllib.request
    import re

    INDEX_CONFIG = {
        "sh000001": "上证指数",
        "sz399001": "深证成指",
        "sz399006": "创业板指",
        "sh000300": "沪深300",
    }

    codes = ",".join(INDEX_CONFIG.keys())
    url = f"https://hq.sinajs.cn/list={codes}"

    try:
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://finance.sina.com.cn/",
        })
        with urllib.request.urlopen(req, timeout=8) as resp:
            text = resp.read().decode("gb2312", errors="replace")

        results = []
        for code, name in INDEX_CONFIG.items():
            prefix = f'var hq_str_{code}="'
            start = text.find(prefix)
            if start == -1:
                continue
            end = text.find('"', start + len(prefix))
            if end == -1:
                continue
            line = text[start + len(prefix):end]
            parts = line.split(",")

            value = float(parts[1]) if len(parts) > 1 and parts[1] else 0
            change_amt = float(parts[2]) if len(parts) > 2 and parts[2] else 0
            change_pct = float(parts[3]) if len(parts) > 3 and parts[3] else 0

            results.append({
                "code": code,
                "name": name,
                "value": value,
                "change": round(change_pct, 2),
                "changeAmount": change_amt,
            })

        return jsonify(results)
    except Exception as e:
        logger.warning(f"指数数据获取失败: {e}")
        return jsonify([]), 502


# ======================== 错误处理 ========================

@app.errorhandler(404)
def not_found(e):
    return jsonify({"error": "Not Found"}), 404


@app.errorhandler(500)
def server_error(e):
    return jsonify({"error": "Internal Server Error"}), 500


# ======================== 启动入口 ========================

if __name__ == "__main__":
    import sys

    PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 5000

    logger.info("=" * 50)
    logger.info("  基金数据代理服务 (AKShare + DailyFund + 东方财富)")
    logger.info(f"  监听: http://0.0.0.0:{PORT}")
    logger.info("")
    logger.info("  接口:")
    logger.info(f"    GET /health                              — 健康检查")
    logger.info(f"    GET /indices                             — ★大盘指数（新浪代理）")
    logger.info(f"    GET /sectors                             — ★行业板块行情（AKShare 真实数据）")
    logger.info(f"    GET /sectors?force=mock                  — 强制模拟板块数据")
    logger.info(f"    GET /sectors/list                        — 板块代码列表")
    logger.info(f"    GET /funds/quote?codes=161725,000311     — ★批量基金估值（天天基金）")
    logger.info(f"    GET /funds/history/<code>?days=30        — 单只基金历史净值")
    logger.info(f"    GET /funds/history/batch?codes=...&days= — ★批量基金历史净值")
    logger.info("=" * 50)

    app.run(host="0.0.0.0", port=PORT, debug=True)

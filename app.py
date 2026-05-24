"""
高考志愿填报推荐系统 - Backend
基于 gaokao.cn 真实数据API - 异步高性能版
"""
import asyncio
import json
import sqlite3
import time
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="高考志愿填报推荐系统")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

BASE_DIR = Path(__file__).parent
CACHE_DIR = BASE_DIR / "cache"
CACHE_DIR.mkdir(exist_ok=True)
DB_PATH = CACHE_DIR / "gaokao.db"

SCHOOL_LIST_URL = "https://static-data.gaokao.cn/www/2.0/school/school_code.json"
PROVINCE_CONFIG_URL = "https://static-data.gaokao.cn/www/2.0/config/81004.json"
SCHOOL_SCORE_URL = "https://static-data.gaokao.cn/www/2.0/schoolspecialscore/{school_id}/{year}/{province_id}.json"

# ============ 数据库 ============

def get_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS school_list (
            school_id TEXT PRIMARY KEY, name TEXT NOT NULL, province_code TEXT
        );
        CREATE TABLE IF NOT EXISTS province_config (
            province_id TEXT PRIMARY KEY, province_name TEXT NOT NULL,
            gaokao_type TEXT, score_full INTEGER, reform_year INTEGER, is_group INTEGER
        );
        CREATE TABLE IF NOT EXISTS school_score (
            school_id TEXT, province_id TEXT, year INTEGER,
            data_json TEXT, fetched_at INTEGER,
            PRIMARY KEY (school_id, province_id, year)
        );
        CREATE INDEX IF NOT EXISTS idx_score_py ON school_score(province_id, year);
    """)
    conn.commit()
    conn.close()

init_db()

# ============ 同步数据加载（启动时执行）============

def load_province_config():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM province_config")
    if c.fetchone()[0] > 0:
        conn.close()
        return
    try:
        resp = httpx.get(PROVINCE_CONFIG_URL, timeout=15)
        for pid, info in resp.json().get("data", {}).items():
            c.execute("INSERT OR REPLACE INTO province_config VALUES (?,?,?,?,?,?)",
                      (pid, info.get("provinceName", ""), info.get("type", ""),
                       info.get("score", 750), info.get("year"),
                       1 if info.get("isGroup") else 0))
        conn.commit()
    except Exception as e:
        print(f"加载省份配置失败: {e}")
    conn.close()

def load_school_list():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM school_list")
    if c.fetchone()[0] > 0:
        conn.close()
        return
    try:
        resp = httpx.get(SCHOOL_LIST_URL, timeout=30)
        for key, info in resp.json().get("data", {}).items():
            c.execute("INSERT OR REPLACE INTO school_list VALUES (?,?,?)",
                      (info["school_id"], info["name"], key[:2] if len(key) >= 2 else ""))
        conn.commit()
    except Exception as e:
        print(f"加载学校列表失败: {e}")
    conn.close()

@app.on_event("startup")
async def startup():
    load_province_config()
    load_school_list()

# ============ 异步数据获取 ============

async def fetch_school_score(school_id: str, province_id: str, year: int,
                               client: httpx.AsyncClient) -> tuple[str, Optional[dict]]:
    """异步获取单个学校的分数数据"""
    url = SCHOOL_SCORE_URL.format(school_id=school_id, year=year, province_id=province_id)
    try:
        resp = await client.get(url, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("code") == "0000" and data.get("data"):
                return school_id, data["data"]
    except Exception:
        pass
    return school_id, None

async def fetch_all_school_scores_async(schools: list[tuple], province_id: str,
                                         year: int) -> dict[str, dict]:
    """并发获取所有学校的分数数据，使用缓存"""
    conn = get_db()
    c = conn.cursor()
    
    results = {}
    uncached = []
    
    # 检查缓存
    for _, sid, _ in schools:
        c.execute("SELECT data_json FROM school_score WHERE school_id=? AND province_id=? AND year=?",
                  (sid, province_id, year))
        row = c.fetchone()
        if row:
            results[sid] = json.loads(row[0])
        else:
            uncached.append(sid)
    conn.close()
    
    if not uncached:
        return results
    
    # 并发获取未缓存的数据
    async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
        sem = asyncio.Semaphore(15)  # 并发限制15个
        
        async def fetch_with_limit(sid: str):
            async with sem:
                return await fetch_school_score(sid, province_id, year, client)
        
        batch_results = await asyncio.gather(*[fetch_with_limit(sid) for sid in uncached])
    
    # 缓存到DB
    conn = get_db()
    c = conn.cursor()
    now = int(time.time())
    for sid, data in batch_results:
        if data:
            results[sid] = data
            c.execute("INSERT OR REPLACE INTO school_score VALUES (?,?,?,?,?)",
                      (sid, province_id, year, json.dumps(data, ensure_ascii=False), now))
    conn.commit()
    conn.close()
    
    return results

# ============ 推荐算法 ============

SCHOOL_TIER = {
    "北京大学": 95, "清华大学": 95, "复旦大学": 94, "上海交通大学": 94,
    "浙江大学": 94, "南京大学": 93, "中国科学技术大学": 93, "哈尔滨工业大学": 92,
    "西安交通大学": 91, "中国人民大学": 93, "北京航空航天大学": 92,
    "北京理工大学": 90, "南开大学": 90, "天津大学": 89, "武汉大学": 90,
    "华中科技大学": 89, "中山大学": 89, "厦门大学": 88, "东南大学": 88,
    "同济大学": 91, "四川大学": 88, "山东大学": 87, "吉林大学": 86,
    "兰州大学": 85, "中南大学": 88, "湖南大学": 87, "大连理工大学": 87,
    "重庆大学": 86, "电子科技大学": 88, "西北工业大学": 87, "华南理工大学": 87,
    "北京师范大学": 90, "华东师范大学": 88, "中国农业大学": 86,
    "西北农林科技大学": 82, "中央民族大学": 84, "东北大学": 85,
    "国防科技大学": 92, "中国海洋大学": 85,
    "北京科技大学": 83, "北京邮电大学": 84, "北京交通大学": 83,
    "北京工业大学": 81, "北京化工大学": 80, "北京外国语大学": 85,
    "中国传媒大学": 82, "中央财经大学": 88, "对外经济贸易大学": 87,
    "中国政法大学": 87, "华北电力大学": 82, "北京林业大学": 79,
    "上海外国语大学": 84, "上海财经大学": 87, "上海大学": 82,
    "华东理工大学": 83, "东华大学": 80,
    "南京航空航天大学": 84, "南京理工大学": 83, "苏州大学": 82,
    "河海大学": 81, "江南大学": 80, "中国药科大学": 80,
    "南京师范大学": 81, "合肥工业大学": 80, "安徽大学": 79,
    "福州大学": 79, "南昌大学": 78, "郑州大学": 79,
    "华中师范大学": 81, "武汉理工大学": 81, "中南财经政法大学": 83,
    "湖南师范大学": 79, "暨南大学": 82, "华南师范大学": 80,
    "西南大学": 79, "西南交通大学": 80, "西南财经大学": 84,
    "云南大学": 77, "西北大学": 80, "西安电子科技大学": 83,
    "长安大学": 79, "陕西师范大学": 78, "太原理工大学": 79,
    "内蒙古大学": 75, "辽宁大学": 78, "大连海事大学": 79,
    "东北师范大学": 79, "哈尔滨工程大学": 81, "河北工业大学": 79,
    "贵州大学": 75, "广西大学": 76, "海南大学": 75, "四川农业大学": 75,
    "东北林业大学": 76, "新疆大学": 72, "石河子大学": 72,
    "青海大学": 72, "宁夏大学": 72, "西藏大学": 70, "延边大学": 74,
    "南方科技大学": 86, "深圳大学": 83, "上海科技大学": 85,
    "中国社会科学院大学": 88, "首都医科大学": 85,
    "南方医科大学": 82, "南京邮电大学": 80, "南京信息工程大学": 79,
    "浙江工业大学": 80, "杭州电子科技大学": 79,
    "上海理工大学": 79, "上海对外经贸大学": 81, "首都经济贸易大学": 80,
    "南京工业大学": 78, "江苏大学": 77, "扬州大学": 76,
    "广东工业大学": 77, "广东外语外贸大学": 78, "广州大学": 75,
    "青岛大学": 76, "山东师范大学": 75, "燕山大学": 77,
    "山西大学": 76, "河南大学": 74, "湘潭大学": 75,
    "重庆邮电大学": 78, "重庆医科大学": 79, "成都理工大学": 76,
    "西安理工大学": 77, "西安建筑科技大学": 76, "西安外国语大学": 75,
    "昆明理工大学": 74, "河北大学": 73, "河北医科大学": 76,
    "安徽医科大学": 77, "江西财经大学": 76, "长沙理工大学": 76,
    "哈尔滨医科大学": 79, "中国医科大学": 81, "东北财经大学": 81,
    "首都师范大学": 79, "北京语言大学": 79, "浙江工商大学": 76,
    "天津财经大学": 76, "南京审计大学": 78, "浙江师范大学": 75,
    "上海师范大学": 75, "杭州师范大学": 74, "天津师范大学": 74,
    "天津科技大学": 73, "天津理工大学": 73, "天津商业大学": 70,
    "天津外国语大学": 72, "河南师范大学": 72, "河南科技大学": 71,
    "河南理工大学": 70, "河南工业大学": 70,
    "辽宁工程技术大学": 68, "辽宁石油化工大学": 66,
    "江西水利电力大学": 65, "江西师范大学": 69, "江西理工大学": 67,
    "华东交通大学": 72, "东华理工大学": 67,
    "安徽师范大学": 73, "安徽工业大学": 71, "安徽理工大学": 70,
    "安徽农业大学": 67, "安徽财经大学": 71,
    "哈尔滨理工大学": 72, "黑龙江大学": 70, "东北石油大学": 68,
    "佳木斯大学": 60, "齐齐哈尔大学": 62,
    "长春理工大学": 71, "东北电力大学": 73, "吉林师范大学": 65,
    "北华大学": 62,
    "沈阳工业大学": 70, "沈阳航空航天大学": 73, "沈阳理工大学": 68,
    "沈阳建筑大学": 68, "沈阳农业大学": 62, "沈阳药科大学": 78,
    "大连交通大学": 72, "大连工业大学": 69, "大连外国语大学": 75,
    "大连民族大学": 65,
    "河北科技大学": 69, "河北农业大学": 63, "河北师范大学": 70,
    "石家庄铁道大学": 71, "华北理工大学": 68,
    "太原理工大学": 79, "中北大学": 73, "太原科技大学": 66,
    "山西医科大学": 74, "山西财经大学": 72,
    "内蒙古工业大学": 62, "内蒙古农业大学": 60, "内蒙古师范大学": 60,
    "内蒙古科技大学": 59, "内蒙古民族大学": 55,
    "辽宁科技大学": 66, "辽宁工业大学": 65, "辽宁师范大学": 67,
    "沈阳化工大学": 65, "沈阳大学": 62,
    "长春工业大学": 66, "吉林农业大学": 60, "长春中医药大学": 68,
    "吉林财经大学": 68,
    "黑龙江科技大学": 62, "黑龙江中医药大学": 65, "哈尔滨商业大学": 64,
    "哈尔滨师范大学": 63,
    "上海工程技术大学": 70, "上海电力大学": 74, "上海应用技术大学": 68,
    "上海第二工业大学": 65,
    "江苏科技大学": 71, "常州大学": 71, "南京邮电大学": 80,
    "南京林业大学": 75, "南京财经大学": 74,
    "浙江理工大学": 77, "中国计量大学": 75, "浙江科技学院": 69,
    "浙江外国语学院": 66, "温州大学": 70,
    "安徽医科大学": 77, "安徽财经大学": 71, "安徽工程大学": 65,
    "福建农林大学": 64, "集美大学": 72, "闽江学院": 60,
    "南昌航空大学": 70, "景德镇陶瓷大学": 60,
    "山东科技大学": 75, "济南大学": 74, "青岛理工大学": 71,
    "山东建筑大学": 67, "齐鲁工业大学": 67, "山东农业大学": 64,
    "青岛农业大学": 62,
    "华北水利水电大学": 68, "郑州轻工业大学": 62, "中原工学院": 58,
    "武汉工程大学": 71, "武汉纺织大学": 63, "湖北工业大学": 70,
    "湖北大学": 72, "三峡大学": 65, "长江大学": 68,
    "湖南科技大学": 71, "中南林业科技大学": 67, "湖南农业大学": 63,
    "南华大学": 67, "湖南工业大学": 64, "吉首大学": 56,
    "广东海洋大学": 66, "东莞理工学院": 65, "五邑大学": 63,
    "深圳技术大学": 73, "佛山科学技术学院": 62,
    "桂林电子科技大学": 73, "桂林理工大学": 66, "广西师范大学": 70,
    "广西医科大学": 74, "广西民族大学": 62,
    "海南医学院": 64, "海南师范大学": 61,
    "重庆交通大学": 73, "重庆理工大学": 72, "重庆工商大学": 68,
    "西南科技大学": 73, "西南民族大学": 65, "西华大学": 66,
    "四川师范大学": 72, "成都大学": 68,
    "贵州医科大学": 72, "遵义医科大学": 68, "贵州师范大学": 63,
    "云南农业大学": 61, "云南师范大学": 70, "云南财经大学": 67,
    "昆明医科大学": 74, "大理大学": 58,
    "西安工业大学": 70, "西安科技大学": 72, "西安石油大学": 68,
    "陕西科技大学": 73, "延安大学": 62,
    "兰州交通大学": 69, "兰州理工大学": 68, "西北师范大学": 67,
    "甘肃农业大学": 58, "兰州财经大学": 62,
    "青海师范大学": 54, "青海民族大学": 52,
    "宁夏医科大学": 66, "北方民族大学": 58,
    "新疆医科大学": 66, "新疆师范大学": 58, "新疆农业大学": 54,
    "塔里木大学": 48,
}

MAJOR_HOTNESS = {
    "人工智能": 96, "计算机科学与技术": 95, "软件工程": 94,
    "数据科学与大数据技术": 94, "信息安全": 92, "网络空间安全": 91,
    "智能科学与技术": 91, "机器人工程": 89, "微电子科学与工程": 90,
    "集成电路设计与集成系统": 91, "电子科学与技术": 88,
    "通信工程": 87, "电子信息工程": 87, "光电信息科学与工程": 84,
    "自动化": 85, "电气工程及其自动化": 87,
    "临床医学": 92, "口腔医学": 94, "药学": 80, "中医学": 78,
    "医学影像学": 82, "护理学": 70, "生物医学工程": 78,
    "金融学": 88, "金融工程": 89, "经济学": 82,
    "会计学": 80, "财务管理": 78, "审计学": 82,
    "法学": 80, "知识产权": 78, "互联网与新媒体": 78,
    "航空航天工程": 86, "飞行器设计与工程": 85,
    "数学与应用数学": 82, "统计学": 80, "应用统计学": 78,
    "车辆工程": 78, "机械工程": 75, "新能源科学与工程": 83,
    "建筑学": 78, "土木工程": 72,
    "汉语言文学": 68, "新闻学": 70, "传播学": 72,
    "网络与新媒体": 78, "英语": 68, "翻译": 72,
    "国际经济与贸易": 75, "财政学": 78, "税收学": 76,
    "工商管理": 72, "市场营销": 68, "人力资源管理": 68,
    "教育学": 65, "学前教育": 60, "小学教育": 62,
    "物理学": 70, "应用物理学": 72, "化学": 62, "生物科学": 68,
    "材料科学与工程": 72, "高分子材料与工程": 70,
}

def get_school_level(name: str) -> str:
    t = SCHOOL_TIER.get(name, 60)
    if t >= 90: return "985高校"
    if t >= 80: return "211高校"
    if t >= 73: return "重点本科"
    return "普通本科"

def get_major_hotness_label(h: int) -> str:
    if h >= 88: return "🔥 王牌热门"
    if h >= 80: return "📈 热门专业"
    if h >= 70: return "📊 中等热门"
    return "📚 传统专业"

def merge_majors(data: dict, target_type: str) -> list[dict]:
    """按目标类型(1=理,2=文)合并所有专业数据"""
    majors = []
    for key, group in data.items():
        type_id = key.split("_")[0]
        if type_id == target_type:
            majors.extend(group.get("item", []))
    return majors

def generate_tags(school_name: str, major_name: str, diff: int) -> list[str]:
    tags = []
    if diff < -5: tags.append("🚀 冲刺")
    elif diff < 5: tags.append("✅ 稳妥")
    else: tags.append("🛡️ 保底")
    t = SCHOOL_TIER.get(school_name, 60)
    if t >= 88: tags.append("🏆 名校")
    h = MAJOR_HOTNESS.get(major_name, 60)
    if h >= 88: tags.append("🔥 热门专业")
    elif h >= 80: tags.append("👍 优势专业")
    return tags

def generate_reason(school: str, major: str, score: int, min_s: int, avg_s: int) -> str:
    diff = score - min_s
    level = get_school_level(school)
    major_hot = MAJOR_HOTNESS.get(major, 60)
    
    if diff < -5:
        s = f"冲刺院校：{school}是{level}"
        s += f"。{major}为该特色专业，建议冲刺报考。去年该专业最低录取{min_s}分，差距{-diff}分"
    elif diff < 5:
        s = f"稳妥院校：{school}是{level}"
        s += f"。{major}方向明确，你的分数匹配度高。去年最低录取{min_s}分，录取概率较大"
    else:
        s = f"保底院校：{school}是{level}"
        s += f"。{major}专业设置合理，录取把握大。去年最低录取{min_s}分，你的分数高出{diff}分"
    
    if major_hot >= 85:
        s += "，该专业为热门方向，就业前景好。"
    elif major_hot >= 75:
        s += "，该专业发展稳定。"
    else:
        s += "。"
    
    return s

def detect_type_ids(all_score_data: dict) -> list[str]:
    """从API返回数据中自动检测省份使用的type_id"""
    types = set()
    for key in all_score_data.keys():
        type_id = key.split("_")[0]
        types.add(type_id)
    return sorted(types)

def map_subject_to_type(province_types: list[str], subject: str) -> str:
    """将文科/理科映射到该省份的type_id"""
    types_str = "_".join(province_types)
    
    # 传统文理: 1=理科, 2=文科
    if types_str in ("1_2", "2_1"):
        return "1" if subject == "理科" else "2"
    # 新高考3+1/2: 2073=物理组(理), 2074=历史组(文)
    elif types_str in ("2073_2074", "2074_2073"):
        return "2073" if subject == "理科" else "2074"
    # 新高考6选3/7选3: type=3 综合
    elif "3" in types_str:
        return "3"  # 不分文理，统一用综合类型
    else:
        # 默认回退
        return province_types[0] if province_types else "1"

async def probe_province_type(province_id: str, year: int) -> list[str]:
    """探测省份的类型系统"""
    # 用清华大学(31)或北京大学(31)的API响应来探测
    for probe_sid in ["31", "47"]:
        url = SCHOOL_SCORE_URL.format(school_id=probe_sid, year=year, province_id=province_id)
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                resp = await c.get(url)
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get("data"):
                        return detect_type_ids(data["data"])
        except Exception:
            pass
    return ["1", "2"]  # 默认回退到传统文理

async def recommend_async(province_id: str, score: int, subject_type: str, year: int = 2024) -> list[dict]:
    """异步推荐算法"""
    # 探测该省份使用的type_id系统
    type_ids = await probe_province_type(province_id, year)
    type_id = map_subject_to_type(type_ids, subject_type)
    
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT school_id, name FROM school_list ORDER BY school_id")
    all_schools = [(r[0], r[1]) for r in c.fetchall()]
    conn.close()
    
    # 按档次排序，优先查重点学校
    school_queue = sorted(all_schools, key=lambda x: SCHOOL_TIER.get(x[1], 0), reverse=True)
    
    # 分批获取：先拿重点学校（前400所），如果够用就不查后面的
    MAX_SCHOOLS = 400
    batch = school_queue[:MAX_SCHOOLS]
    
    score_data = await fetch_all_school_scores_async(
        [(SCHOOL_TIER.get(n, 60), sid, n) for sid, n in batch],
        province_id, year
    )
    
    # 收集候选
    candidates = []
    for sid, name in batch:
        if sid not in score_data:
            continue
        majors = merge_majors(score_data[sid], type_id)
        if not majors:
            continue
        mins = [m.get("min", 999) for m in majors if m.get("min")]
        if not mins:
            continue
        school_min = min(mins)
        avgs = [m.get("average", 0) for m in majors if m.get("average")]
        school_avg = sum(avgs) / len(avgs) if avgs else school_min
        
        # 筛选：用户分数在 ±50 分范围内
        if abs(score - school_min) > 50 and score < school_min - 10:
            continue
        
        # 保存该学校的所有可报专业（不限制数量）
        uniq = {}
        for m in majors:
            mn = m.get("sp_name", "")
            if not mn:
                continue
            if mn not in uniq:
                uniq[mn] = {
                    "name": mn,
                    "min": m.get("min", 0),
                    "avg": m.get("average", 0),
                    "lq_num": m.get("lq_num", "0"),
                    "batch": m.get("local_batch_name", "本科一批"),
                }
        # 按热门度排序，不限数量
        sorted_majors = sorted(uniq.values(), key=lambda x: MAJOR_HOTNESS.get(x["name"], 0), reverse=True)
        
        for major in sorted_majors:
            hot = MAJOR_HOTNESS.get(major["name"], 60)
            # 评分：分数匹配度(40) + 学校档次(30) + 专业热度(30)
            sd = score - major["min"]
            match_s = 40 if abs(sd) <= 5 else max(5, 40 + sd * 2) if sd < 0 else max(15, 40 - sd)
            total_s = match_s + SCHOOL_TIER.get(name, 60) * 0.3 + hot * 0.3
            
            candidates.append({
                "school_name": name, "school_tier": SCHOOL_TIER.get(name, 60),
                "major_name": major["name"], "major_hot": hot,
                "min_score": major["min"], "avg_score": major["avg"] or school_avg,
                "score": score, "score_diff": score - major["min"],
                "lq_num": major.get("lq_num", "0"),
                "batch_name": major.get("batch", "本科一批"),
                "_score": total_s
            })
    
    candidates.sort(key=lambda x: x["_score"], reverse=True)
    
    # 去重：同一学校最多2个专业
    seen_schools = {}
    # 收集每所学校的所有专业信息
    school_all_majors = {}
    for c in candidates:
        school = c["school_name"]
        if school not in school_all_majors:
            school_all_majors[school] = []
        school_all_majors[school].append(c)
    
    final = []
    for c in candidates:
        if c["school_name"] in seen_schools and seen_schools[c["school_name"]] >= 2:
            continue
        seen_schools[c["school_name"]] = seen_schools.get(c["school_name"], 0) + 1
        school = c["school_name"]
        
        # 构建该校所有可报专业列表
        all_majors_for_school = []
        seen_major_names = set()
        for mc in school_all_majors.get(school, []):
            mn = mc["major_name"]
            if mn not in seen_major_names:
                seen_major_names.add(mn)
                all_majors_for_school.append({
                    "name": mn,
                    "min_score": mc["min_score"],
                    "score_diff": mc["score_diff"],
                    "hotness": mc["major_hot"],
                })
        
        final.append({
            "rank": len(final) + 1,
            "school_name": school,
            "school_level": get_school_level(school),
            "major_name": c["major_name"],
            "batch": c.get("batch_name", "本科一批"),
            "your_score": c["score"],
            "min_score": c["min_score"],
            "avg_score": c["avg_score"],
            "score_diff": c["score_diff"],
            "admit_count": c.get("lq_num", "0"),
            "tags": generate_tags(school, c["major_name"], c["score_diff"]),
            "reason": generate_reason(school, c["major_name"],
                                      c["score"], c["min_score"], c["avg_score"]),
            "tier_score": c["school_tier"],
            "major_hotness": c["major_hot"],
            "all_majors": all_majors_for_school,
        })
        if len(final) >= 10:
            break
    
    return final

# ============ API ============

@app.get("/api/provinces")
def api_provinces():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT province_id, province_name, gaokao_type FROM province_config ORDER BY province_id")
    rows = [{"id": r[0], "name": r[1], "type": r[2]} for r in c.fetchall()]
    conn.close()
    return {"provinces": rows}

@app.get("/api/recommend")
async def api_recommend(
    province: str = Query(...), score: int = Query(..., ge=0, le=750),
    subject: str = Query(...), year: int = Query(2024)
):
    if subject not in ["文科", "理科"]:
        raise HTTPException(400, "请选择文科或理科")
    
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT province_id FROM province_config WHERE province_name=?", (province,))
    row = c.fetchone()
    conn.close()
    if not row:
        raise HTTPException(400, f"未找到省份: {province}")
    pid = row[0]
    
    start = time.time()
    results = await recommend_async(pid, score, subject, year)
    elapsed = time.time() - start
    
    return JSONResponse({
        "province": province, "score": score, "subject": subject,
        "year": year, "count": len(results), "elapsed": round(elapsed, 1),
        "recommendations": results,
    })

@app.get("/", response_class=HTMLResponse)
def index():
    html_path = BASE_DIR / "templates" / "index.html"
    if html_path.exists():
        return HTMLResponse(html_path.read_text(encoding="utf-8"))
    return HTMLResponse("<h1>高考志愿填报推荐系统</h1>")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
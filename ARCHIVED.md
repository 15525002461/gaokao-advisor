# 📦 归档版本 (v1.0)

> **本版本已停止维护。** 

## 原因
依赖的数据源 `https://static-data.gaokao.cn/www/2.0/schoolspecialscore/...` 
已**全部返回 404**（阿里云 OSS 静态资源下架），核心推荐功能已无法工作。

## 新版
**`gaokao-advisor-henan`** — 按省份深度服务的新版本
- 🆕 数据源切换到 [教育在线 eol.cn](https://gaokao.eol.cn/)（公开无反爬）
- 🆕 采用"位次法"推荐（不依赖逐校数据，更稳定）
- 🆕 先聚焦河南（2025新高考改革元年），再扩展其他省份

📌 详见：https://github.com/15525002461/gaokao-advisor-henan

## 旧版本快照
- `app.py` (26KB) — FastAPI 后端
- `templates/index.html` (19KB) — 暗色玻璃风前端
- 数据源：`static-data.gaokao.cn` 静态 API
- 当时用各省新高考 type_id 自动适配

> 这个版本作为"全国通用版"的尝试保留，代码仍有参考价值。

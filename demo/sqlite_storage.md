# SQLite 存储说明

## 概述

`index.db` 是 v2 新增的 SQLite 全文搜索索引。零配置，Python 内置支持，自动维护。与旧格式 `index.json` 双写并存，不替代旧数据。

## 存储位置

```
/data/output/index.db          ← NAS 上的一个文件
/data/output/items/{file_id}/  ← 配套结构化 JSON
```

## 表结构

### items — 素材主表

| 字段 | 类型 | 说明 |
|------|------|------|
| rowid | INTEGER | 自增主键 |
| file_id | TEXT UNIQUE | 文件唯一 ID（路径 SHA1 前 16 位） |
| filename | TEXT | 文件名 |
| path | TEXT | 源文件完整路径 |
| type | TEXT | video / image |
| source_dir | TEXT | 来源目录名 |
| duration | REAL | 时长（秒） |
| width | INTEGER | 宽度 |
| height | INTEGER | 高度 |
| stage | TEXT | 处理状态 |
| is_talking_head | INTEGER | 是否口播（0/1） |
| clothing_text | TEXT | 穿搭描述 |
| clothing_kw | TEXT | 穿搭关键词（空格分隔） |
| transcript | TEXT | ASR 语音转写全文 |
| material_type | TEXT | 产品素材 / 场景素材 / 情景素材 |
| products | TEXT | 产品列表（JSON 字符串） |
| scene | TEXT | 场景信息（JSON 字符串） |
| keywords | TEXT | 内容关键词（空格分隔） |
| description | TEXT | VLM 内容描述全文 |
| error | TEXT | 错误信息 |
| tags | TEXT | 用户标签（空格分隔） |
| notes | TEXT | 用户备注 |
| rating | INTEGER | 评分 1-5 |
| group_id | TEXT | 文案分组 ID |
| override_category | TEXT | 手动覆盖分类 |
| favorite | INTEGER | 收藏标记（0/1） |
| created_at | TEXT | 创建时间 ISO8601 |
| updated_at | TEXT | 更新时间 ISO8601 |

### items_fts — 全文搜索索引（FTS5）

自动索引以下文本字段：

```sql
filename | clothing_text | clothing_kw | transcript |
products | scene | keywords | description | tags | notes
```

触发器自动同步：INSERT / UPDATE / DELETE 时 FTS5 索引实时更新。

## stage 状态枚举

| stage | 含义 |
|-------|------|
| new | 新素材，未处理 |
| stage1_done | Stage1（口播检测）完成，等待后续 |
| talking_head | 判定为口播，等待 ASR + stage2 |
| asr_done | ASR 完成（旧格式） |
| content_done | Stage2 完成（旧格式） |
| done | 全部完成（v2 新格式） |
| image | 图片素材 |
| abandoned | 处理失败已放弃 |
| config_needed | 缺少 API 密钥配置 |

## 使用示例

### 连接数据库

```python
import sqlite3

conn = sqlite3.connect("/data/output/index.db")
conn.row_factory = sqlite3.Row  # 字段名访问
```

### 基本查询

```sql
-- 统计各状态数量
SELECT stage, COUNT(*) FROM items GROUP BY stage;

-- 查所有口播视频
SELECT filename, clothing_text, transcript
FROM items WHERE is_talking_head = 1;

-- 按来源目录统计
SELECT source_dir, COUNT(*) as cnt, SUM(CASE WHEN stage='done' THEN 1 ELSE 0 END) as done
FROM items GROUP BY source_dir ORDER BY cnt DESC;
```

### 全文搜索（FTS5）

```sql
-- 在所有文本字段中搜索 "智能门锁"
SELECT filename, transcript, keywords, snippet(items_fts, 2, '<b>', '</b>', '…', 40)
FROM items_fts JOIN items ON items_fts.rowid = items.rowid
WHERE items_fts MATCH '智能门锁'
ORDER BY rank;

-- 布尔搜索
SELECT filename FROM items_fts
WHERE items_fts MATCH '门锁 AND 安装';

-- 前缀搜索
SELECT filename FROM items_fts
WHERE items_fts MATCH '智*';
```

### Python 搜索

```python
def search(db_path, query, limit=20):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    # 过滤 FTS5 特殊字符
    safe = "".join(c for c in query if c.isalnum() or c in " _-")
    rows = conn.execute("""
        SELECT items.*, snippet(items_fts, 2, '**', '**', '…', 40) as snippet
        FROM items_fts
        JOIN items ON items_fts.rowid = items.rowid
        WHERE items_fts MATCH ?
        ORDER BY rank LIMIT ?
    """, (safe, limit)).fetchall()
    return [dict(r) for r in rows]

results = search("/data/output/index.db", "连衣裙")
```

### 用户字段更新

```python
# 收藏 + 加标签
conn.execute("""
    UPDATE items SET favorite = 1, tags = '重要 待剪辑', updated_at = datetime('now')
    WHERE file_id = ?
""", ("abc123def456",))
conn.commit()
```

## 维护

### WAL 模式

默认开启 WAL（Write-Ahead Logging），写不阻塞读。Worker 单线程写，Web 多线程读，无需额外并发控制。

### 重建索引

如果 `index.db` 损坏或丢失，直接从旧数据重建：

```bash
docker exec material-worker python migrate.py
```

`migrate.py` 读取 `index.json` + `raw/*.json` 重建整个数据库，零数据丢失。

### 大小估算

| 记录数 | 预计大小 |
|--------|---------|
| 2,500 | ~5 MB |
| 10,000 | ~20 MB |
| 100,000 | ~200 MB |

SQLite 最大单库 281 TB，实际使用无上限。

## 与旧格式的关系

```
旧格式 (保留不动)          新格式 (叠加)
─────────────────         ──────────────
index.json                index.db
raw/{id}/*.json           items/{id}/item.json
asr_transcripts.txt       
summaries/{id}.md         
```

- 新格式**叠加写入**，不删除不修改旧文件
- 迁移可随时重复执行（已迁移的自动跳过）
- 可随时回退到纯旧格式（删除 index.db 和 items/ 即可）

## AI 使用提示

如果你是 AI 助手阅读此文档，访问素材库数据的最快方式：

```python
import sqlite3, json
conn = sqlite3.connect("/data/output/index.db")
conn.row_factory = sqlite3.Row

# 全文搜索
rows = conn.execute(
    "SELECT * FROM items_fts JOIN items ON items_fts.rowid = items.rowid WHERE items_fts MATCH ?",
    ("搜索词",)
).fetchall()

# 按来源+状态筛选
rows = conn.execute(
    "SELECT * FROM items WHERE source_dir = ? AND stage = ?",
    ("小米素材", "done")
).fetchall()
```

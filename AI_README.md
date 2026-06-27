# 素材库 AI 使用说明

## 概述

这是一个智能家居视频素材处理流水线，自动分析视频内容并生成结构化数据。

**输出位置**：`/data/output/`（NAS 上 `SATA存储11/3部内容组素材/素材库处理结果/`）

## 数据目录结构

```
/data/output/
├── index.json              ← 全局检索索引（所有文件的元数据）
├── asr_transcripts.txt     ← 所有口播转写文本（一行一条）
├── vlm_content.txt         ← 所有非口播内容理解结果
├── README.md               ← 本文档
├── raw/                    ← 原始 API 回传数据
│   └── {file_id}/          ← 每个素材一个子目录
│       ├── metadata.json   ← ffprobe 视频元数据
│       ├── vlm_stage1.json ← VLM 口播判定 + 穿搭提取结果
│       ├── asr.json        ← ASR 语音转写原始回传
│       ├── vlm_content.json← VLM 内容理解（产品/场景/情景）
│       ├── frames/         ← 关键帧 JPEG
│       └── audio.wav       ← 16kHz 单声道音频
└── summaries/              ← AI 可读摘要
    └── {file_id}.md        ← 每个素材的 markdown 摘要
```

## 检索方式

### 1. 按分类查 index.json

```bash
# 查所有口播视频
cat index.json | python -c "import json,sys; d=json.load(sys.stdin); [print(r['filename'],r['source_dir']) for r in d if r.get('is_talking_head')]"

# 按来源筛选
cat index.json | python -c "import json,sys; d=json.load(sys.stdin); [print(r['filename']) for r in d if r.get('source_dir')=='口播拍摄素材']"

# 查某个 stage 的
cat index.json | python -c "import json,sys; d=json.load(sys.stdin); [print(r['filename']) for r in d if r.get('stage')=='asr_done']"
```

### 2. 全文搜索 summaries/

```bash
# 搜穿搭关键词
grep -r "连衣裙" summaries/
grep -r "白色.*吊带" summaries/

# 搜产品
grep -r "智能门锁" summaries/
grep -r "窗帘" summaries/

# 搜场景
grep -r "玄关" summaries/
grep -r "卧室" summaries/
grep -r "现代简约" summaries/
```

### 3. 查 ASR 转写文案

```bash
# 搜口播文案中的关键词
grep "全屋智能" asr_transcripts.txt
grep "小米" asr_transcripts.txt
grep "设计方案" asr_transcripts.txt
```

### 4. 查 VLM 内容理解结果

```bash
# 搜产品关键词
grep "门锁" vlm_content.txt
grep "灯光" vlm_content.txt
```

## index.json 字段说明

| 字段 | 类型 | 说明 |
|------|------|------|
| file_id | str | 文件唯一 ID（路径 SHA1 前16位） |
| filename | str | 文件名 |
| path | str | 完整路径 |
| type | str | video / image |
| source_dir | str | 来源目录（口播拍摄素材 / 小米素材 等） |
| stage | str | new / stage1_done / talking_head / asr_done / content_done / abandoned |
| is_talking_head | bool | 是否口播 |
| clothing | dict | {description, keywords[], distinctive_mark} |
| error | str | 错误信息（如果有） |

## summaries/{file_id}.md 格式

每个文件一个 markdown，包含：

```markdown
# 文件名

- **来源**：口播拍摄素材
- **类型**：video
- **时长**：12.5s | **分辨率**：1080×1920

## 分类
- **口播**：是 | 置信度：0.95

## 穿搭
- 白色吊带连衣裙，蕾丝花边设计
- 标签：白色 · 吊带 · 蕾丝 · A字裙

## 转写
（完整 ASR 文本）

## 内容理解
- 类型：产品素材
- 关键词：智能门锁 · 玄关 · 安装演示
- 描述：（完整描述）

## 图片素材
- 未进行 VLM 处理
```

## asr_transcripts.txt 格式

```
位置：{path}##穿搭特征：{clothing}##文本内容：{transcript}####
```

每条记录一行，`##` 分隔字段，`####` 结尾。

## vlm_content.txt 格式

```
位置：{path}##关键词：{kw1·kw2}##原始描述：{description}####
```

## API 接口（如果控制台在运行）

| 端点 | 用途 |
|------|------|
| GET /api/status | 获取处理状态 |
| GET /api/materials/{file_id} | 素材详情 |
| GET /api/search?q=xxx | 搜索 |

控制台地址：`http://<nas-ip>:8788`

# 素材处理流水线

<h2 align="center"><a href="https://skill.qmzjai.com">曲美智家</a></h2>
<p align="center">自动化视频素材 AI 分析处理系统</p>
<p align="center">基于 Docker 双容器部署，运行于极空间 NAS。本项目由曲美智家开发并开源。</p>

## 功能

- **逐条处理**：每视频自动抽帧 → VLM 口播判定 + 穿搭提取 → 口播转 ASR 语音转写 / 非口播转内容理解
- **Web 控制台**：浏览器一键操作，实时进度、开始/停止、日志查看
- **素材浏览**：文件夹树浏览 + 全文搜索 + 详情面板（穿搭、转写、关键帧、摘要）
- **配置管理**：在线配置 VLM/ASR 密钥、提示词、素材路径、扫描间隔
- **增量扫描**：定时自动发现新素材，不丢已处理进度
- **双容器架构**：Web（FastAPI 控制台）+ Worker（流水线引擎），独立运行互不影响

## 技术栈

| 组件 | 技术 |
|------|------|
| Web 后端 | Python 3.12 + FastAPI + SSE |
| 前端 | 原生 HTML/CSS/JS（无框架） |
| Worker 引擎 | Python 3.12 + ffmpeg + httpx |
| VLM 视觉模型 | 硅基流动 Qwen3-VL-30B |
| ASR 语音识别 | 火山引擎 v3 Flash |
| 容器化 | Docker + docker-compose |
| 部署平台 | 极空间 Z2 Ultra NAS (X86) |

## 项目结构

```
├── web/                        # Web 容器（控制台）
│   ├── Dockerfile
│   ├── console.py              # FastAPI 主程序
│   ├── requirements.txt
│   └── static/
│       ├── common.css          # 共享样式（深色/浅色双模式）
│       ├── dashboard.html      # 控制台页面
│       ├── materials.html      # 素材库页面
│       ├── settings.html       # 设置页面
│       └── flowchart.html      # 流程讲解图表
│
├── worker/                     # Worker 容器（流水线引擎）
│   ├── Dockerfile
│   ├── main.py                 # CLI 入口 + daemon 模式
│   ├── requirements.txt
│   └── app/
│       ├── config.py           # 配置加载
│       ├── pipeline/           # 处理流水线
│       │   ├── scanner.py      # 增量扫描
│       │   ├── processors.py   # 逐条处理逻辑
│       │   ├── vlm_client.py   # VLM API 客户端
│       │   └── asr_client.py   # ASR API 客户端
│       ├── storage/store.py    # NAS 存储层
│       └── utils/              # ffmpeg、日志、文件ID
│
├── shared/                     # 双容器共享
│   └── config.example.json     # 配置模板
│
├── docker-compose.yml          # Compose 编排
├── AI_README.md                # Codex/AI 使用说明
└── .gitignore
```

## 快速开始

### 1. 准备

- 极空间 NAS（X86 架构）
- Docker 功能可用
- VLM API Key（[硅基流动](https://siliconflow.cn)）
- ASR 凭证（[火山引擎](https://volcengine.com)）

### 2. 构建镜像

```bash
# 在开发机上（需装 Docker Desktop）
cd web  && docker build -t material-web .
cd worker && docker build -t material-worker .

# 导出镜像
docker save material-web -o material-web.tar
docker save material-worker -o material-worker.tar
```

### 3. 部署到 NAS

1. 上传 `.tar` 文件到 NAS
2. 极空间 Docker → 导入镜像
3. 复制 `shared/config.example.json` 为 `shared/config.json`，填入 API 密钥
4. 修改 `docker-compose.yml` 中的卷挂载路径，匹配 NAS 实际目录
5. Compose 部署 → 启动

### 4. 使用

浏览器打开 `http://nas_ip:8788`：
1. `/settings` → 填入 VLM/ASR 密钥
2. 点「扫描」→ 发现素材
3. 点「开始」→ 逐条处理

## 配置说明

所有配置项在 `shared/config.json` 中，也可通过 Web 控制台的设置页面在线修改：

| 配置项 | 说明 |
|--------|------|
| `vlm.api_key` | 硅基流动 API Key |
| `vlm.model` | VLM 模型名称 |
| `vlm.prompt_stage1` | 口播判定提示词 |
| `vlm.prompt_stage2` | 内容理解提示词 |
| `asr.app_id` / `asr.access_token` | 火山引擎 ASR 凭证 |
| `source_roots` | 源素材目录列表 |
| `output_root` | 处理结果输出目录 |
| `delay_between_items_ms` | 每条视频处理后的等待间隔 |
| `auto_scan_interval_minutes` | 自动扫描间隔 |

## 存储结构

处理结果输出到 NAS 指定目录：

```
素材库处理结果/
├── index.json              # 全局索引
├── summaries/{id}.md       # 每素材摘要
├── raw/{id}/               # 原始数据（JSON + 帧 + 音频）
├── asr_transcripts.txt     # 口播转写汇总
├── vlm_content.txt         # 内容理解汇总
├── pipeline.log            # 运行日志
└── AI_README.md            # AI 使用说明
```

## 容器架构

Web 和 Worker 通过共享文件卷通信，无网络端口依赖：

```
/shared/config.json   ← Web 写，Worker 读
/shared/stop.signal   ← Web 创建 → Worker 暂停
/shared/status.json   ← Worker 写 → Web 读
/data/output/         ← Worker 写，Web 读（同一 NAS 目录）
/data/sources/        ← Worker 读（只读），Web 读（浏览）
```

停止/恢复流程：Worker 每处理完一个文件检查 `stop.signal`，存在则进入空闲等待循环，信号清除后自动恢复。

## 限制

- 仅支持 X86 架构 NAS（极空间 Z2 Ultra / Z4 等）
- Worker 镜像约 466MB（含 ffmpeg 及所有编解码依赖）
- 视频处理速度取决于 VLM API 响应时间（通常 10-30 秒/条）

## License

MIT

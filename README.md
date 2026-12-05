# 冷库录像字节取回台（Cold-Store Video Retrieval）

排障场景：从冷库中取一段**样例录像的原始字节**。样例录像只读、按条带落盘，
每条带含 **2 份数据片 + 1 份 XOR 校验片**，每片带 **SHA-256 摘要**。
Flask 网页支持填写字节区间、取回时限、读片次数上限，并可对任意一片
**加延迟**或**模拟损坏**；取回过程中发出的每次读取都占用额度，
坏片可在额度内用 XOR 重建（重建片同样验摘要），时限内取齐才能下载，
迟到的片不能让已失败的请求恢复可下载。

## 一条命令启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

- 容器内监听 `8000`，宿主机映射 `8080`。
- 镜像构建时自动生成只读归档：12 条带 × 3 片，片长 64 KiB，录像共 1.5 MiB。
- 健康检查：`curl http://localhost:8080/api/health`。
- 端到端自测（宿主机有 Python 3 即可，仅用标准库）：

```bash
python3 scripts/selftest.py http://localhost:8080
```

页面上的四个一键预设分别对应：跨条带读取、坏片重建、限额失败、超时+迟到片。

## 本地裸跑（无 Docker 时）

```bash
python3 -m pip install -r requirements.txt
python3 -m app.archive_builder --root archive        # 生成只读归档（已随自测生成过）
python3 -m gunicorn --worker-class gthread --workers 1 --threads 16 \
    --bind 127.0.0.1:8080 app.main:app
# 或开发模式：python3 -m app.main （默认 8000 端口）

python3 -m unittest discover -s tests -v              # 引擎单测（7 项）
python3 scripts/selftest.py http://127.0.0.1:8080     # HTTP 全链路自测（40 项断言）
```

## 主要接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 取回表单 + 最近任务 |
| GET | `/archive` | 全部条带/分片/摘要清单 |
| POST | `/submit` | 表单提交，303 跳转任务页 |
| POST | `/api/jobs` | JSON 创建任务 `{start,end,time_limit,max_reads,delay_ref,delay_ms,corrupt_ref}` |
| GET | `/jobs/<id>` | 任务状态页（轮询渲染） |
| GET | `/api/jobs/<id>` | 任务 JSON：状态、读片账本、重建记录、计数、用时、结果摘要 |
| GET | `/jobs/<id>/download` | 仅 `ready` 可下载，否则 409 |
| GET | `/api/archive` / `/api/health` | 归档几何与摘要 / 健康检查 |

## 目录

```
app/
  archive_builder.py   确定性生成样例录像 + 条带 + XOR 校验片 + manifest 摘要
  storage.py            归档只读访问、片定位、故障注入读、SHA-256 校验
  engine.py             参数校验、Job/JobStore、取回编排、时限/额度/重建/迟到语义
  main.py               Flask 路由与页面
  templates/ static/     中文取回页、任务页、摘要页与轮询脚本
scripts/
  build_archive.py      归档生成 CLI
  selftest.py           HTTP 端到端自测（40 断言）
tests/test_engine.py    引擎级单测（7 项）
Dockerfile docker-compose.yml requirements.txt
DELIVERY.md             实现说明 / 实测结果 / 待补项（交付核对文档）
```

详细设计与本轮实测数据见 **[DELIVERY.md](DELIVERY.md)**。

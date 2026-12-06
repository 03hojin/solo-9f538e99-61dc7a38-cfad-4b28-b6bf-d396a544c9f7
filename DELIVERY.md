# 交付说明：冷库录像字节取回台

- 交付日期：2026-12-05
- 工作目录：`/workspace`（git 仓库，基线提交 `57a878f`；本轮在基线上新增条带补片功能）
- 本轮主题：归档页“条带补片”入口 + 独立可写补片卷 + 取回读补片 + 重启可用
- 启动方式：`docker compose up --build`，浏览器打开 <http://localhost:8080>
- 自测入口：`python3 scripts/selftest.py http://localhost:8080`（纯标准库）

---

## 1. 需求对照

| 需求（原题） | 实现 | 验证 |
| --- | --- | --- |
| 从冷库取一段录像的原始字节供排障 | 归档源 `sample_video.bin`（确定性合成的带帧结构字节流，1.5 MiB），按字节区间取回原始字节，下载文件即区间原始字节 | 自测 A7/B7 下载字节 SHA-256 与引擎比对的原片区间摘要一致 |
| 用 Flask 做取回页 | `app/main.py` + Jinja 页面 + 原生 JS 轮询；表单页 `/`、任务页 `/jobs/<id>`、摘要页 `/archive` | `GET /`、`/archive`、`/jobs/<id>` 均 200；表单 POST 303 跳转实测通过 |
| 样例录像只读、分条带落盘 | 生成后 `chmod 0444`：`sample_video.bin` 与 `shards/stripe_XXXX_{data0,data1,parity}.bin`、`manifest.json` 全部只读；运行期不写归档 | `ls -l` 可见 `-r--r--r--`；故障注入只发生在读返回值 |
| 每条带两份数据片、一份 XOR 校验片、各片摘要 | 12 条带 ×（data0 + data1 + parity=`data0 XOR data1`），片长 64 KiB；`manifest.json` 记录每片路径/偏移/长度/SHA-256 与整段录像摘要；`/archive` 页面逐片展示 | `/api/archive` 返回 36 片且每片 64 位 hex 摘要；自测 [0] |
| 网页填字节区间、取回时限、读片次数上限 | 表单三个必填项 + 服务端范围校验（左闭右开、不越界、时限 0.05–300s、上限 1–64）；首页五个一键预设（新增“从已发布补片读”） | 自测 E1–E5；非法表单返回 400 并回显错误 |
| 可给一片加延迟或模拟损坏 | 两个片下拉（36 片，按条带/角色分组）+ 延迟毫秒；损坏片下拉。延迟在只读层 `time.sleep`；损坏在读出字节中部翻转 `0xA5`，不改盘 | 自测 D（2000ms 延迟）、B/C（`5:data0` 损坏） |
| 发出读取就占次数 | `Job.begin_read` 在提交读线程前于锁内 `reads_issued += 1` 并落账，成功/失败/超时均不回退 | C2 上限 2 时实发恰为 2；D3 超时后计数仍为 1；A2 恰为 6 |
| 可等原片，也可在额度内重建 | 先顺序读区间所需数据原片并验摘要；摘要不符则按条带用另一份数据片 + parity 做 XOR 重建；修复读同样占额度 | A 全原片；B 坏片后 3 读 1 重建成功 |
| 实读和重建的片都要验摘要 | 每次读 worker 内计算 SHA-256 对清单；重建后计算摘要对清单，不符即 `verify_failed` 失败 | B3/B4/B5；单测 `test_corrupt_data_shard_rebuilt` |
| 时限内取齐才可下载整段 | 硬截止 `deadline=start+time_limit`，发读前与 `future.result(timeout=remaining)` 双重检查；全部片校验通过且组装结果与只读原片区间逐字节摘要一致才 `ready`；下载路由只认 `ready`，否则 409 | A/B 可下载；C/D 下载 409（C5/D4/D8） |
| 迟到的片不能让已失败请求变为可下载 | 任务状态机终态化（`fail()` 幂等，`succeed()` 遇到 failed 直接返回）；超时后不等待 Future，迟到读回填时被标记 `late_ignored`；下载闸门每次实时检查状态 | D5–D8：迟到标记出现后任务仍 failed、计数不增、下载仍 409；单测 `test_timeout_then_late_shard_ignored` |
| 页面显示实发读片数和用时 | 任务页指标卡：实发读片数、摘要通过/不符、重建数、总用时（ms 实时）、迟到数；账本表逐片显示状态/耗时/摘要；JSON 提供 `reads_issued`、`elapsed_ms` | 浏览器链路与 API 均验证；自测打印各任务用时 |
| 用 Docker Compose 启动 | `Dockerfile`（python:3.12-slim，构建期生成归档、非 root 用户、HEALTHCHECK、gunicorn gthread 单 worker 16 线程）+ `docker-compose.yml`（`8080:8000`、健康检查、`ARCHIVE_DIR`） | YAML 解析与结构校验通过；**本沙箱无 Docker 运行时，未实跑 compose**（见第 4、5 节） |
| 交付前核对改动 + 自测 + 写清实现/实测/待补 | 见本文档第 3–6 节 | — |
| **（本轮新增）归档页给条带加补片入口** | `/archive` 每行三片显示“盘上摘要核对”状态与每行补片按钮 `POST /stripes/<n>/patch`；另有 `POST /api/stripes/<n>/patch` 与 `GET /api/patches`。页面展示补片卷与已发布清单 | 自测 F0/F1/F3/F5/F13/F14；`inspect_stripe` 单测 |
| **（本轮新增）按清单摘要核对三片** | `app/repair.py::inspect_shard` 逐一读取落盘文件计算 SHA-256 对 `manifest.json`，区分 `ok` / `digest_mismatch` / `missing`；已被补片覆盖的片标 `patched_over`（逻辑上可用） | 单测 `test_two_faults_unrepairable_no_publish` 等；自测 F1/F2 |
| **（本轮新增）只有一片异常才 XOR 重建** | `patch_stripe` 统计“仍会阻断取回的异常片”（坏且无补片覆盖）；`anomaly_count == 1` 才重建，0 片返回 `already_ok`，≥2 片返回 `unrepairable` 并报告原因 | F13（0 片）F6（2 片 409）F3（1 片 patched） |
| **（本轮新增）重建片验过摘要才发布** | `PatchStore.publish` 先比对期望 SHA-256，不符抛 `verify_failed` 不写盘；通过后写唯一命名 `.tmp` → fsync → `os.replace` → 更新索引 | F4 重建摘要 == 清单；单测 `test_single_fault_rebuilt_and_published` |
| **（本轮新增）发布到独立可写卷、原归档只读** | `PATCH_DIR=/app/patch`（Compose 命名卷 `patch-data`）；所有写操作仅在补片卷；归档 `chmod 0444` 后不再被写 | 自测全程后 `ls -l archive/shards` 仍 `-r--r--r--`；`/tmp/simroot` 镜像布局复核 |
| **（本轮新增）两片以上异常/写入失败报告原因并保留已发布补片** | `unrepairable` / `publish_failed` / `verify_failed` 状态与中文原因；发布失败不删除既有条目（`publish` 失败不触碰旧索引） | F6 409 no publish；单测 `test_patch_volume_unwritable_keeps_existing` |
| **（本轮新增）新取回直接读补片、照常计次验摘要** | 任务创建时把区间覆盖的数据片来源固定为 `patch`（已有补片）或 `archive`；读 worker 对补片同样算 SHA-256 对清单，`begin_read` 同样占次数 | F7/F8：1 读、source=patch、digest_ok、reads_issued=1；F10 下载字节 == 清单摘要 |
| **（本轮新增）容器重启后补片可用** | `PatchStore` 启动从 `index.json` 加载并逐片复核摘要；坏/缺失条目自动作废；`.tmp` 只在陈旧时清理 | 重启实测：同卷新进程 `patch_count=1`，取回 source=patch、1 读 ready；单测 `test_patch_survives_restart` |
| **（本轮新增）在途取回沿用任务开始时来源 / 发读时选补片** | `params.shard_sources` 固定区间数据片来源；修复配料片未固定时在发读时查补片（`_pick_source`）；补片读失败退回归档并记账 | 单测 `test_patch_source_pinned_at_job_start`、`test_repair_ingredient_uses_patch_published_at_dispatch`、`test_fetch_falls_back_when_patch_vanishes` |
| **（本轮新增）任何取回看不到写到一半的片** | 发布用唯一临时名 + `os.replace` 原子替换，索引仅在完整写入后登记；读路径只读正式文件名；启动只清理 >60s 的 `.tmp` | 单测 `test_partial_write_never_visible_during_publish`（并发 20 轮读发布中的片，零半片）、`test_leftover_tmp_not_visible` |
| **（本轮新增）Compose 带一个可补和一个无法补的坏片样例** | `app/seed_faults.py` 构建期破坏条带 5 data0（单片，可补）与条带 8 data0+data1（两片，不可补）；`ARG SEED_FAULTS=1` 控制 | 自测 F1/F2/F6/F11；`/tmp/simroot` 按 Dockerfile 步骤模拟构建后 55/55 |

## 2. 实现

### 2.1 归档布局（`app/archive_builder.py`、`app/storage.py`）

- 几何参数：`SHARD_SIZE=64 KiB`，`STRIPE_COUNT=12`；条带大小 `2×64 KiB=128 KiB`；
  录像 `12×128 KiB = 1,572,864 B（1.5 MiB）`，恰好整除，无尾填充。
- 样例录像为**确定性字节流**（固定种子 `20261205`）：32 字节头 `COLDVID1` +
  若干 `FRM1` 帧头（帧号/载荷长度）+ 4096 字节确定性帧载荷，末尾精确补齐。
  不依赖 ffmpeg/网络，镜像构建可重复。
- 条带 `i` 的全局字节区间为 `[i*128KiB, (i+1)*128KiB)`：
  `data0=[i*S, i*S+K)`、`data1=[i*S+K, (i+1)*S)`、
  `parity = data0 XOR data1`。
- `manifest.json` 是权威摘要源：每片 `{key, stripe, role, file, digest_file,
  offset_in_video, size, sha256}`，另含整段录像 SHA-256 与 XOR 规则说明；
  同时为每片生成标准 `stripe_XXXX_<role>.bin.sha256` 侧车摘要（实测
  `cd archive/shards && sha256sum -c *.sha256` → 36/36 OK）。
  归档文件、侧车与清单生成后置 `0444`。
- `Archive` 只做只读访问：`read_shard(ref, delay_seconds, corrupt)`、
  `verify_digest`、`source_slice_digest`（终验用，不计读片次数）。

### 2.2 区间 → 取回计划（`app/engine.py::build_plan`）

请求区间 `[start,end)`（左闭右开）映射到首尾条带之间的所有条带；
每条带计算与区间相交的数据片（data0/data1）及**片内偏移** `req_lo/req_hi`。
例如默认预设 `[65536, 458752)` = 6 个连续数据片：
`0:data1, 1:data0, 1:data1, 2:data0, 2:data1, 3:data0`（自测 A 精确断言该序列）。

### 2.3 任务状态机与账本

```
pending ──mark_running──▶ running ──全部必需片校验通过 + 组装终验一致──▶ ready（可下载）
                              │
                              ├── 超过 deadline            ──▶ failed/timeout
                              ├── 额度不足无法发下一读      ──▶ failed/quota
                              ├── 修复所需片也摘要不符      ──▶ failed/unrecoverable
                              ├── 重建片摘要不符/组装不一致  ──▶ failed/verify_failed
                              └── I/O 或引擎异常           ──▶ failed/read_error|internal
```

- `Job` 带 `RLock`；`records` 是逐片读账本（seq、ref、purpose=primary/repair、
  delay_ms、status、duration_ms、sha256、digest_ok、late_ignored、note），
  `rebuilds` 是重建记录（目标片、输入两片、XOR 公式、重建摘要与期望摘要）。
- **计数原子性**：`begin_read` 在同一把锁内检查 `status==running` 与
  `reads_issued < max_reads`，随后 seq++、`reads_issued++`、追加 `in_flight` 记录。
- **时限**：`deadline_mono = monotonic() + time_limit`；每次 `_issue_and_wait`
  先登记计数，再以 `future.result(timeout=remaining)` 等待。超时即 `job.fail("timeout")`。
- **读线程池**：模块级 `ThreadPoolExecutor(32)` 跑物理读+校验；超时的 Future
  不取消（睡眠中的读无法强杀），worker 完成后 `Job.finish_read` 发现任务已终态，
  将记录改写为 `late_ignored` 并保留物理状态（`physical_status`）。
  `Job.fail/succeed` 对已终态任务幂等，从机制上保证迟到结果不能翻案。
- **重建**：某必需数据片摘要不符时，`_repair_stripe` 依次取得
  同条带 `data(1-k)` 与 `parity`（已读过且校验通过的直接复用，否则发修复读、占额度），
  计算 `missing = other_data XOR parity`，校验重建 SHA-256 == 清单摘要后才放入
  `verified`。2 数据 + 1 XOR 体制可容忍任意单片损坏；若修复配料片本身也坏则
  `unrecoverable`。
- **组装终验**：按片内偏移把校验过的整片片数据拷进 `bytearray(end-start)`，
  计算结果 SHA-256，并与直接读取只读原片对应区间的摘要比较；一致才
  `succeed(result_bytes, ...)`。结果字节保存在 Job 内存中供下载。

### 2.4 Web 层（`app/main.py`、模板、静态资源）

- `POST /api/jobs`（JSON 或表单）与 `POST /submit`（表单，303 到任务页）共用
  `RetrievalParams.from_mapping` 校验；错误分别返回 400 JSON 或带错误回显的 400 页面。
- `GET /api/jobs/<id>` 返回完整 JSON（参数、状态、原因中文标签、计数、
  `elapsed_ms`、账本、重建、结果摘要）。
- `GET /jobs/<id>/download`：**唯一下载闸门**——非 `ready`/无结果一律 409 JSON；
  ready 时返回 `application/octet-stream`，文件名
  `cold_video_bytes_<start>_<end>.bin`，带 `X-Result-Sha256` 与 `Cache-Control: no-store`。
- 前端：`index.html` 表单含区间/时限/上限/延迟片+毫秒/损坏片，五个预设按钮（新增补片来源预设）
  （跨条带、坏片重建、限额失败、超时迟到）一键填参；`job.html` 首屏由
  `partials/job_snapshot.html` **服务端渲染完整状态快照**（横幅、指标卡、下载闸门、
  账本、重建表），`job.js` 随后每 600ms 轮询 `/api/jobs/<id>` 并整体接管渲染，
  终态停止轮询（禁用 JS 也能看到首屏快照与 API 链接）；`archive.html` 展示 36 片摘要表。
  所有动态文本经 HTML 转义。
- 运行模型：gunicorn `--worker-class gthread --workers 1 --threads 16`，
  JobStore 为进程内字典；每任务另起一个 daemon 线程跑编排，HTTP 轮询由 gthread 承接。

### 2.5 容器化（`Dockerfile`、`docker-compose.yml`）

- 基础镜像 `python:3.12-slim`；先装 `requirements.txt`（Flask 3.0.3、gunicorn 23.0.0）
  再拷代码以利用层缓存。
- 构建期执行 `python -m app.archive_builder --root /app/archive` 生成归档，
  `chmod -R a+rX`，创建 uid 10001 的 `appuser` 并 `chown`，运行期以非 root 启动。
- 镜像内置 HEALTHCHECK 打 `/api/health`；Compose 映射 `8080:8000`、
  注入 `ARCHIVE_DIR=/app/archive`、`restart: unless-stopped` 并带同等健康检查。
- **本轮新增**：构建期在归档生成后执行 `app.seed_faults` 放置两个坏片样例
  （`ARG SEED_FAULTS=1` 控制）；`mkdir -p /app/patch` 并随 `appuser` 一起 `chown`；
  注入 `PATCH_DIR=/app/patch`；Compose 新增命名卷 `patch-data:/app/patch`。
- **本轮新增**：`.dockerignore` 排除本地 `patch/`（补片卷不进镜像）。

### 2.6 补片卷与补片入口（本轮新增：`app/patches.py`、`app/repair.py`、`app/seed_faults.py`）

**补片卷布局与不变量**

```
/app/patch/
  index.json     # 权威索引 {patches: {"5:data0": {...sha256, source_refs, job_id, ...}}}
  manifest.json  # 派生最小清单（便于人工核对）
  blobs/stripe_XXXX_<role>.bin
```

- **只写补片卷**：`PatchStore` 所有路径都在 `patch_root` 内，归档路径只被读取；
  归档页补片与取回重建发布都不会写 `ARCHIVE_DIR`。
- **原子发布**：`publish` 先核对期望 SHA-256，再用 `tempfile.mkstemp` 写唯一命名
  `.tmp` → `flush`+`fsync` → `os.replace` → 索引原子替换。写盘与索引更新在同一把锁内，
  读者只会看到“没有”或“完整”的文件。写一半的片只以随机后缀 `.tmp` 存在，
  从不被读取；启动只清理修改时间 >60s 的 `.tmp`（避免误删其他实例正在写的临时文件）。
- **重启可用**：启动从 `index.json` 加载，逐片复核落盘 SHA-256；缺失/不符的条目
  自动作废并持久化。索引损坏则按空索引启动，不影响归档取回。
- **发布失败语义**：写入或索引失败 → `PatchError("patch_write_error")`；已发布条目
  与字节保持原样。`repair.patch_stripe` 在发布前先检查补片卷可写，不可写直接报
  `publish_failed`，不白做功。
- **补片入口状态**（`POST /api/stripes/<n>/patch` 返回、表单页跳转带提示）：
  `already_ok`（三片一致或异常片已被已发布补片覆盖）/ `patched`（重建并发布）/
  `unrepairable`（≥2 片异常，409）/ `publish_failed`（507）/ `verify_failed`（500）/
  `invalid_stripe`（404）。归档页补片表单统一 303 回 `/archive?patch_status=…`。
- **“异常片”口径**：盘上坏但**已有可用补片**的片标为 `patched_over`，不计入阻断性
  异常，因此补片成功后归档页显示该条带已无异常，取回会直接读补片。

**取回读补片（`app/engine.py`）**

- 任务创建时 `RetrievalParams.from_mapping(..., patches)` 用 `build_plan` 找出区间覆盖的
  数据片，凡补片卷已有该片即把 `shard_sources[key]="patch"`；**任务开始时的来源固定**，
  取回全程（原片读与 XOR 重建配料）沿用；未固定的修复配料片在**发读时**查补片
  （`_pick_source`）。两种路径都满足“任务开始时来源”与“发读时可选已发布补片”。
- 读 worker 增加 `source` 参数：`patch` 时经 `PatchStore.read` 读字节（内部再核对索引摘要），
  `archive` 时走原 `read_shard`；两条路径都对清单做 SHA-256 校验、都经 `begin_read` 占额度，
  账本新增 `source`/`source_label`。
- 补片读取失败（缺片/读取错误/摘要不符）→ 记 `patch_events`，在额度与时限内退回归档原片
  重读一次（重读同样计数）；若仍不可用再走原有 XOR 重建逻辑。
- 重建成功且摘要通过后，`_repair_stripe` 调 `PatchStore.publish` 发布补片；发布失败只记
  `publish_events`（`patch_events` 中 `publish_failed`），**不使取回失败**，已发布补片保留。
  任务页显示“已发布补片”表与补片事件提示。
- 组装终验仍以只读原片区间摘要（`source_slice_digest`）为准，因此“读补片”取回的结果
  与原片逐字节一致。

## 3. 复现实验的命令

```bash
# 方式一：Docker Compose（交付的主路径）
docker compose up --build
python3 scripts/selftest.py http://localhost:8080

# 方式二：本机裸跑（本次实测采用，命令与 Dockerfile 的 CMD 等价，仅端口绑 127.0.0.1:8080）
python3 -m pip install --user -r requirements.txt
python3 -m app.archive_builder --root archive
python3 -m app.seed_faults --root archive          # 可选：放置可补/不可补两个坏片样例
python3 -m gunicorn --worker-class gthread --workers 1 --threads 16 \
    --bind 127.0.0.1:8080 --timeout 120 app.main:app   # 补片卷默认 ./patch，可用 PATCH_DIR 覆盖
python3 -m unittest discover -s tests -v
python3 scripts/selftest.py http://127.0.0.1:8080
```

## 4. 实测结果

### 4.0 本轮（补片功能）实测（2026-12-05 22:14–23:55）

**环境**：同一沙箱，仍**无 docker / podman**，`docker compose up --build` 未实跑（见第 6 节）。
本轮通过 get-pip 用户态安装 Flask 3.0.3 / gunicorn 23.0.0 / PyYAML 6.0.2，并额外
**按 Dockerfile 的构建步骤在 `/tmp/simroot` 模拟镜像布局**（`python -m app.archive_builder`
→ `python -m app.seed_faults` → 只读归档 + 独立 `patch/` → 用 Dockerfile 同款 gunicorn 参数
`--bind 127.0.0.1:8000` 起服务），对 `http://127.0.0.1:8000` 跑完整自测。

**单测：20/20 通过**（原 7 项 + 新增 13 项）

```
$ python3 -m unittest discover -s tests -v
Ran 20 tests in 0.967s
OK
```
新增 `tests/test_patches.py` 覆盖：单片异常重建发布、两片异常拒绝、健康条带无操作、
补片卷不可写保留既有补片、新取回读补片并计 1 次、来源固定、补片中途消失退回归档再重建、
修复配料发读时选补片、重启加载（含坏字节被作废）、陈旧 `.tmp` 不对外可见、
并发读发布中的片零半片、构建期坏片确实改变盘上字节。

**HTTP 端到端自测：55/55 通过（退出码 0）**

```
$ python3 scripts/selftest.py http://127.0.0.1:8000
=== 结果：55 通过 / 0 失败 ===
全部自测通过 ✅
```
原有 A–E 40 项全部保持通过；新增 F 段 15 项（F0–F14）：

- `F1` 条带 5 恰好 1 片异常；`F3` 补片 → 200 `patched`；`F4` 重建摘要 == 清单、
  文件在 `blobs/`
- `F2` 条带 8 两片异常；`F6` 补片 → **409 `unrepairable`**，不发布
- `F7/F8` 新取回 `ready`，账本首读 `source=patch`、`digest_ok=true`、`reads_issued=1`
- `F10` 下载字节 SHA-256 == 清单中 `5:data0` 摘要
- `F11/F12` 两片异常条带取回 → `failed/unrecoverable`，下载 **409**
- `F13` 健康条带补片 → `already_ok`（不发布）；`F14` 表单补片不可补条带 → 303 带回原因
- 同一服务**重复跑第二遍**仍 55/55：补片入口幂等返回 `already_ok`（F3 分支），
  取回仍读补片（F8）。

**重启后补片可用（实测）**

```
# 停掉 gunicorn，保留 /tmp/t4p 补片卷，用同一 ARCHIVE_DIR/PATCH_DIR 重起
$ curl /api/health      -> patch_count: 1
$ POST /api/jobs {"start":655360,"end":720896,...}   # 条带 5 data0（归档盘上仍是坏片）
-> ready; records=[("5:data0","patch","ok","digest_ok=True")]; reads_issued=1; match_source=True
```

**归档只读复核**：自测全程（含补片、取回、失败场景）后，
`ls -l /tmp/simroot/archive/shards/stripe_0005_data0.bin` 仍为 `-r--r--r--`；
补片只在 `/tmp/simroot/patch/blobs/`。`/tmp/simroot/archive` 三片异常状态仍保持
（条带 5 坏片被 `patched_over` 覆盖，条带 8 两片异常）。

**失败/边界场景实测**：`POST /api/stripes/8/patch` → 409 `unrepairable`；
`POST /api/stripes/99/patch` → 404 `invalid_stripe`；补片来源任务加 3000ms 延迟、时限 1s
→ `failed/timeout`、`late_ignored=true`、下载 409（迟到不翻案在补片来源下同样成立）。
`/archive` 页 200（34 867 字节，含 12 个补片表单与补片卷表）；`job.js`/`app.js`
`node --check` 通过；`compileall` 通过；Compose YAML 解析后 `environment` 含
`ARCHIVE_DIR`/`PATCH_DIR`、`volumes` 为 `patch-data:/app/patch`。

**本轮发现并修复的问题**：构建期坏片样例最初用“片中点翻转 0xA5”，恰好与引擎模拟损坏
的注入点位重合，导致“对坏片再注入一次损坏”把它翻回正确值、摘要反而通过（B/C 场景
误判 ready）。已改为在片首 1/4、3/4 处翻转不同字节，避开注入点位；并在
`seed_faults` 中做了幂等保护（已坏片不重复翻转）。另有并发测试暴露 `PatchStore`
启动清理会误删另一实例正在写的固定名 `.tmp`，已改为唯一命名临时文件 + 只清理陈旧 `.tmp`。

### 4.0.1 基线（首轮）实测记录（2026-12-05 18:36–18:50）

**环境说明（如实记录，首轮相同）**：该沙箱为 Linux 7.0 x86_64，仅有 `/usr/bin/python3`（3.11.2），
**没有 docker / podman / nerdctl 二进制，没有 `/var/run/docker.sock`，也没有 sudo/apt**，
因此 `docker compose build/up` 无法在本环境实际执行。我通过 get-pip 引导用户态 pip，
安装 Flask 3.0.3、gunicorn 23.0.0、PyYAML 6.0.2，并用 **Dockerfile 中完全相同的
gunicorn 参数**在 `127.0.0.1:8080` 起服务完成全部 HTTP 实测；Compose 文件经 PyYAML
解析与结构核对，Dockerfile 经逐行审查（构建步骤均为标准指令）。Docker 路径的最终
实跑留待有 Docker 的环境（命令已就绪，见第 6 节待补项）。

### 4.1 引擎单元测试（首轮基线）：7/7 通过

```
$ python3 -m unittest discover -s tests -v
test_cross_strip_six_shards ... ok
test_timeout_then_late_shard_ignored ... ok
test_defaults_ok ... ok
test_from_mapping_rejects_bad ... ok
test_quota_below_primary_count ... ok
test_quota_blocks_repair ... ok
test_corrupt_data_shard_rebuilt ... ok
----------------------------------------------------------------------
Ran 7 tests in 0.433s
OK
```

覆盖：跨 4 条带 6 片序列与字节一致性、坏片 XOR 重建（3 读）、限额阻断修复（2 读）、
限额低于必需原片数（3 读）、0.1s 时限 + 400ms 延迟的迟到标记与终态不可翻案、
参数校验与默认值。

### 4.2 HTTP 端到端自测（首轮基线）：40 项断言全部通过（退出码 0）

```
$ python3 scripts/selftest.py http://127.0.0.1:8080
=== 结果：40 通过 / 0 失败 ===
全部自测通过 ✅
```

三个指定场景的实测证据：

**A. 跨条带读取**（区间 `[65536, 458752)`，跨条带 0–3，时限 10s，上限 12，无故障）

- `A1 ready`；`A2 实发读片数 == 6`（实测 `reads_issued=6`，用时约 5–7 ms）
- `A3 片序列 == [0:data1, 1:data0, 1:data1, 2:data0, 2:data1, 3:data0]`
- `A4 6 片全部 status=ok 且 digest_ok=true，reconstruction_count=0`
- `A5 结果长度 393216 = 6×65536`；`A6 result.sha256 == source_slice_sha256`
- `A7 下载 HTTP 200，393216 B，下载字节 SHA-256 == 任务结果摘要`
- `A8 Content-Disposition: attachment; filename="cold_video_bytes_65536_458752.bin"`
  且 `X-Result-Sha256` 一致

**B. 坏片重建**（区间 `[655360, 720896)` = 条带 5 的 data0；注入 `5:data0` 损坏；上限 4）

- `B1 ready`（约 10–13 ms）；`B2 实发读片数 == 3`
- 账本实测：`seq1 5:data0 primary → digest_mismatch（digest_ok=false）`；
  `seq2 5:data1 repair → ok`；`seq3 5:parity repair → ok`
- `B5 重建记录 1 条：ref=5:data0，公式 5:data1 XOR 5:parity，digest_ok=true，
  sha256 == expected_sha256`
- `B6 组装结果与原片区间一致（match_source=true，长度 65536）`
- `B7` 下载 200；下载字节 SHA-256 == 任务结果 == manifest 中 `5:data0` 的摘要
  （即损坏片被 XOR 精确还原）。

**C. 限额失败**（同 B 的区间与损坏片，`max_reads=2`）

- `C1 status=failed, reason=quota`，消息含“读片次数上限 2 已用尽”
- `C2 reads_issued == 2`：坏原片（seq1）+ 修复配料 `5:data1`（seq2）发出后，
  再要读 parity 时额度耗尽
- `C3 reconstruction_count=0`、`C6 事后 GET 仍为 failed/quota`
- `C5`：`GET /jobs/<id>/download` → **HTTP 409**。

**D. 时限与迟到片**（条带 7 data0，`delay_ref=7:data0, delay_ms=2000, time_limit=1`）

- `D1 failed/timeout`；`D2 任务在约 1s 时终态（脚本断言墙钟 < 2.5s，未等满 2s 延迟）
- `D3 reads_issued == 1`；`D4 失败当下下载 409`
- 轮询等到后台读在 ~2s 完成：`D5 该记录被标记 late_ignored=true`（物理状态 ok）
- `D6 任务仍 failed/timeout`；`D7 计数仍为 1`；`D8 迟到后下载仍 **409**`

**E. 参数校验/404**：`start>=end`、`end>video_size`、`max_reads=0`、
非法片标识 `99:data0` 均 400；未知任务 404 —— 5 项全过。

### 4.3 页面表单与静态资源核对

- 模拟浏览器表单 `POST /submit`（默认跨条带参数）：`303 → /jobs/45c1a565ca89`；
  `GET /jobs/<id>` 200 且含 `id="job-root"` 与 `data-job-id`；该任务 API 为
  `ready, reads=6, elapsed≈11.5ms`；下载 200 / 393216 B / 文件名正确。
- 非法表单 `POST /submit`：400，页面含“参数校验失败”与转义后的
  “字节区间需满足 起始 &lt; 结束”错误回显。
- 任务页服务端首屏快照（最终代码，重启 gunicorn 后实测）：发起 B 场景任务后
  立即抓 `/jobs/<id>`，首屏即含 `job-root`、请求参数、六个指标卡与读片账本；
  任务终态后再抓页面，断言成功横幅、`href="/jobs/<id>/download"` 下载按钮、
  “XOR 重建记录 / 重建摘要通过”、“摘要不符（坏片）”、`5:data0`/`5:parity`
  账本行全部存在，且页面无 `UndefinedError/Traceback`、仍引入 `job.js`（7/7 检查通过）。
- `node --check app/static/job.js`、`node --check app/static/app.js` 语法通过（环境有 node）。
- `python3 -m compileall app scripts tests` 通过；`yaml.safe_load(docker-compose.yml)` 通过，
  服务/端口/构建上下文结构正确。
- 归档 CLI 包装器实测：`python3 scripts/build_archive.py --root /tmp/wrapper-arch
  --shard-size 4096 --stripes 2` 生成 6 个片；
  `create_app(archive_dir=/tmp/fresh-auto-archive2)` 在**空目录首次启动时自动构建**
  默认归档，Flask test client 跑完整条带任务 `ready, reads=2` 且下载 131072 B。

### 4.4 自测中发现并修复的问题（核对过程留痕）

1. `/archive` 页面首次实测 500：模板里误用 Jinja 未内置的 `min()` → 改为视图预算
   `start_offset/end_offset`。
2. 自测脚本一度把 `/api/archive` 的 `shards`（列表）当字典索引、以及两处三元组解包
   错误 → 修正脚本（应用代码无此问题）。
3. 测试基类辅助方法原名 `run` 覆盖了 `unittest.TestCase.run` → 改名 `execute_job`。
修复后单测与 40 项 HTTP 断言连续多轮全绿；加入服务端首屏快照、为每片补
`.sha256` 侧车摘要并重启为最终代码树后，**最后一轮复核**（2026-12-05 18:50:07，
日志 `/tmp/selftest-final3.log`）仍为 **40 PASS / 0 FAIL、退出码 0**
（A 用时 4.2 ms、B 用时 12.3 ms）；同轮前后 `unittest` 为 **7 tests OK**，
`sha256sum -c` 侧车 **36/36 OK**；Dockerfile CMD JSON、Compose YAML、
`compileall`、`node --check` 均通过。

## 5. 交付前改动核对

- **本轮改动文件**：新增 `app/patches.py`、`app/repair.py`、`app/seed_faults.py`、
  `tests/test_patches.py`；修改 `app/engine.py`（片来源、补片读、发布、账本/事件字段）、
  `app/main.py`（`PatchStore`、`/stripes/<n>/patch`、`/api/stripes/<n>/patch`、
  `/api/patches`、`/archive` 状态数据）、`app/templates/archive.html`（核对列、
  补片按钮、补片卷表）、`app/templates/partials/job_snapshot.html` 与
  `app/static/job.js`（来源列、补片发布表、补片事件）、`app/templates/index.html` 与
  `app/static/app.js`（片来源说明与补片预设）、`app/templates/base.html`（页脚）、
  `Dockerfile`、`docker-compose.yml`、`.gitignore`、`.dockerignore`、`README.md`、
  `scripts/selftest.py`、`DELIVERY.md`。
- 基线提交为 `57a878f`（`initial: platform archive`）；工作树相对基线有新增/修改，
  按惯例**未代为 git commit**。注意本轮开始时 git 索引里曾记录基线文件为“已删除”
  （`git status` 显示 `D`），工作树文件实际存在；本轮只改了工作树，未动索引。
- 代码规模约 3,900 行（含模板/JS/测试/脚本）；`archive/`（本地生成的只读归档）与
  新增的 `patch/`（运行期补片卷）均被 `.gitignore` 忽略，`archive/`、`patch/` 也被
  `.dockerignore` 排除，镜像构建期自行生成归档，不会把本机产物或 `__pycache__`
  打进交付。
- 安全面自查：补片入口的路由参数 `stripe` 为 `<int>` 且有范围校验；写操作路径全部
  由 `PatchStore` 基于固定文件名模板构造，不接受用户文件名；补片字节发布前强制核对
  SHA-256；归档路径只读；任务 ID 仍仅作内存字典键；模板动态内容转义。
- 进程模型与 Compose 一致（单 gunicorn worker + 16 线程），本轮实测即用该模型。
- 代码规模约 2,600 行（含模板/JS/测试/脚本）；`archive/`（本地生成的 1.5 MiB 只读归档）
  已被 `.gitignore` 忽略且被 `.dockerignore` 排除，镜像在构建期自行生成，
  不存在把本机产物或 `__pycache__` 打进交付的问题。
- 安全面自查：任务 ID 为 `uuid4().hex` 仅作内存字典键与路由参数；片标识经
  `ShardRef.parse` + 清单键双重校验；下载不接触以任务 ID 命名的文件；
  故障注入不改任何落盘文件；模板动态内容转义；无外部服务、无密钥。
- 进程模型与 Compose 一致（单 gunicorn worker + 16 线程），本次实测即用该模型。

## 6. 待补项 / 已知限制

1. **Docker Compose 实跑验收待做**：本沙箱仍无 Docker 运行时，未能执行
   `docker compose up --build`。本轮改为**按 Dockerfile 步骤在 `/tmp/simroot` 模拟镜像
   布局**（构建归档 → `seed_faults` → 只读归档 + 独立 `patch/` → 同款 gunicorn 参数）
   并跑自测 55/55；但真实的镜像构建、命名卷 `patch-data` 跨 `docker compose down/up`
   的持久化、以及容器内非 root 用户对 `/app/patch` 的写权限，仍需在有 Docker 的环境
   验收一次：`docker compose up --build` → `python3 scripts/selftest.py
   http://localhost:8080`（预期 55/55）→ `docker compose restart` 后确认
   `/api/health` 的 `patch_count` 仍 >0 且取回 `source=patch`。Dockerfile 目标 Python
   3.12 而本地实测为 3.11，仍应以真实构建为准。
2. **任务状态仅在进程内存**：容器重启任务与结果字节丢失；当前刻意采用单 worker。
   若要多副本/多 worker 或重启可查，需把 `JobStore` 换成 Redis/DB，
   结果字节落 `var/jobs/<id>.bin` 或对象存储，并让下载路由读盘。
3. **无认证/授权/审计与限流**：定位为内网排障工具；暴露到公网前需加登录、
   CSRF（当前表单无 token）、速率限制与操作审计。
4. **样例录像是合成字节**（带 `FRM1` 帧结构的确定性数据），不是可播放的真实
   编码视频；本需求取的是“录像原始字节区间”，管线与编码无关。若要更贴近真实，
   可把 `archive_builder._generate_video` 换成生成/拷入一个小 MP4，
   只要长度仍为 `stripe_count*2*shard_size`（或让 builder 支持尾条带填充/变长片），
   其余引擎与页面不变。
5. **故障模型较克制**：每任务支持 1 片延迟 + 1 片损坏（可同片）；当前坏片后直接
   走 XOR 重建，没有“原片重读一次”的重试策略，也未模拟两片以上故障
   （代码对修复配料片再坏已有 `unrecoverable` 兜底，但 UI 未提供多故障选择）。
6. **时限粒度**：截止判定在编排线程的发读/等待点；线程池中的阻塞读不能被强杀，
   靠“超时终态 + 迟到标记 + 下载闸门”保证语义正确（已实测），但被放弃的读线程
   会占用池容量直到物理读结束；高并发下可给读池做有界队列与每任务隔离。
7. **前端未做真实浏览器自动化截图**：JS 通过语法检查，页面壳（含补片按钮/核对列/
   补片卷表）、API、轮询数据结构经 HTTP 链路验证；建议人工在浏览器点一遍五个预设、
   在归档页点一次补片并观察任务页“来源=补片”“已发布补片”表格。
8. **补片卷的并发与多实例**：`PatchStore` 以进程内锁 + 原子替换保证单进程/多线程下
   “看不到半片”；多进程同时发布同一片时依赖 `os.replace` 原子性与后写者胜出，
   索引文件也是整文件原子替换，可能出现短暂“索引旧于字节”的情况（读取时会复核
   摘要并作废不符条目，不会误用坏字节），但补片计数/审计在多实例下不聚合。
   若要多副本共享补片卷，建议给索引加文件锁或换成数据库。
9. **补片不自动触发**：归档页补片是显式操作；取回过程中重建成功会自动发布，
   但“归档里坏片、且从未有人取回/补片”时，归档页只显示异常等待人工点补片。
   若希望启动时自动巡检并补片，可在启动钩子里调 `repair.list_stripes` + 逐条
   `patch_stripe`（需评估启动耗时与误报风险）。
10. 可选增强：增加 Prometheus 指标（实发读片数、超时/配额失败计数、重建/发布补片次数）、
    补片卷 GC/容量上限与校验巡检、任务列表分页与持久化、下载 Range 支持、
    CI 中运行 `unittest` + `selftest`（可用 `flask` 测试客户端或 docker compose 起栈）。

# 冷库录像字节取回台 —— 单镜像交付
# 归档（样例录像 + 条带分片 + 清单摘要）在构建阶段生成并置为只读，
# 运行期的延迟 / 损坏均为取回任务的读层故障注入，不改动落盘归档。
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    ARCHIVE_DIR=/app/archive \
    PATCH_DIR=/app/patch

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 应用代码与归档生成脚本
COPY app /app/app
COPY scripts/build_archive.py /app/scripts/build_archive.py

# 生成只读样例归档：12 条带 × (2 数据片 + 1 XOR 校验片)，片长 64 KiB
# 另按 SEED_FAULTS 放置两个坏片样例（只在镜像构建期写一次，之后归档只读）：
#   * 条带 5 data0 摘要不符 -> 归档页可补片（单片异常）；
#   * 条带 8 data0 与 data1 均不符 -> 无法补片（两片异常）。
# 补片卷 /app/patch 独立于归档，运行期唯一可写目录。
ARG SEED_FAULTS=1
RUN python -m app.archive_builder --root /app/archive \
    && if [ "$SEED_FAULTS" = "1" ]; then \
         python -m app.seed_faults --root /app/archive; \
       fi \
    && mkdir -p /app/patch \
    && chmod -R a+rX /app/archive \
    && useradd --system --uid 10001 appuser \
    && chown -R appuser:appuser /app /app/patch

USER appuser

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=5s --start-period=5s --retries=12 \
    CMD python -c "import urllib.request; raise SystemExit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3).status == 200 else 1)"

# 单进程 + 多线程：任务表保存在进程内存中，后台取回线程与轮询请求共存。
# 横向扩展需把 JobStore 换成外部存储（见 DELIVERY.md 待补项）。
CMD ["python", "-m", "gunicorn", "--worker-class", "gthread", "--workers", "1", "--threads", "16", "--bind", "0.0.0.0:8000", "--timeout", "120", "app.main:app"]

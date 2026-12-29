"""
【Google Cloud Serverless 异步事件驱动 AI 流水线 (Cloud Run + Pub/Sub + Firestore + Secret Manager)】

核心云原生架构内核：
1. 生产者-消费者异步解耦 (Producer-Consumer via Cloud Pub/Sub)：
   - /api/enqueue-batch (生产者)：毫秒级批量接收跨国客户询盘，写入 Firestore 初始状态并并发投递至 Pub/Sub Topic，前端零阻塞秒回。
   - /pubsub/worker (无服务器消费者)：由 Pub/Sub Push 订阅自动触发唤醒 Cloud Run 实例并发消费，闲置时自动缩容至 0 台 ($0.00)。
2. 无状态容器 + Serverless 状态共享 (Stateless Compute + Firestore)：
   - 每个自动裂变的 Cloud Run 实例拥有独立 INSTANCE_ID，通过 Firestore 实时共享任务进度与接单实例 ID。
3. 至少一次投递与故障自愈 (At-Least-Once Delivery & Auto-Retry)：
   - 支持开启“模拟首次 AI 崩溃 (HTTP 500)”混沌实验：首次返回 500 NACK 后，Pub/Sub 自动重投递并在第 2 次完成自愈。
"""

import base64
import json
import os
import time
import uuid
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from google.cloud import firestore, pubsub_v1
from pydantic import BaseModel

from json_utils import extract_json_dict

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

PROJECT_ID = os.environ.get("GOOGLE_CLOUD_PROJECT") or os.environ.get("GCP_PROJECT_ID") or "project-84c12051-f932-4f76-9e6"
PUBSUB_TOPIC = os.environ.get("PUBSUB_TOPIC", "inquiry-ai-tasks")
COLLECTION_NAME = "serverless_ai_tasks"

# 当前无服务器容器实例的唯一指纹（高并发自动扩容多个实例时，可在前端直观看到不同实例并行接单！）
INSTANCE_ID = f"{os.environ.get('K_REVISION', 'cloudrun')}-{uuid.uuid4().hex[:5]}"

DEEPSEEK_CHAT_URL = "https://api.deepseek.com/chat/completions"
GEMINI_OPENAI_CHAT_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"

_db_client: firestore.Client | None = None
_pub_client: pubsub_v1.PublisherClient | None = None


def get_db() -> firestore.Client:
    global _db_client
    if _db_client is None:
        _db_client = firestore.Client(project=PROJECT_ID)
    return _db_client


def get_publisher() -> pubsub_v1.PublisherClient:
    global _pub_client
    if _pub_client is None:
        _pub_client = pubsub_v1.PublisherClient()
    return _pub_client


app = FastAPI(title="GCP Serverless Event-Driven AI Pipeline")


class BatchEnqueueRequest(BaseModel):
    inquiries: list[str]
    simulate_first_crash: bool = False


CLASSIFY_SYSTEM_PROMPT = """你是跨境制造企业的高级外贸商机分级与自动回复 AI 引擎。
请对输入的海外买家询盘完成商机定级与专业英文回复草拟，并严格只输出如下合法 JSON 对象（不要输出 markdown 代码块）：
{
  "tier": "S级高优大单" 或 "A级常规询价" 或 "B级售后/技术咨询",
  "summary_cn": "一句话中文提炼客户国家/核心诉求/预估采购规模与跟进优先级",
  "reply_en": "2-4句礼貌、专业、不违规承诺死期或最低价的英文首轮回复"
}
分级标准：
- 明确提及批量采购(>=100件/整柜/分销商/OEM长期合作) -> "S级高优大单"
- 普通询价、问适配或拿样 -> "A级常规询价"
- 安装疑问、物流催单或质量反馈 -> "B级售后/技术咨询"
"""


async def analyze_inquiry_with_llm(inquiry_text: str) -> tuple[dict, str]:
    """调用 Secret Manager 注入的 DeepSeek Key（带重试与可选 Gemini 备用降级）执行商机分级与英文回复生成"""
    deepseek_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    gemini_key = os.environ.get("GEMINI_API_KEY", "").strip()

    candidates = []
    if deepseek_key:
        candidates.append((DEEPSEEK_CHAT_URL, deepseek_key, "deepseek-chat"))
    if gemini_key:
        candidates.append((GEMINI_OPENAI_CHAT_URL, gemini_key, "gemini-2.5-flash"))
    if not candidates:
        raise RuntimeError("未检测到 DEEPSEEK_API_KEY 或 GEMINI_API_KEY（请确认已通过 Secret Manager 挂载密钥）")

    last_err = ""
    async with httpx.AsyncClient(timeout=45.0) as client:
        for url, key, model_name in candidates:
            for _ in range(2):
                try:
                    resp = await client.post(
                        url,
                        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                        json={
                            "model": model_name,
                            "messages": [
                                {"role": "system", "content": CLASSIFY_SYSTEM_PROMPT},
                                {"role": "user", "content": inquiry_text},
                            ],
                            "temperature": 0.2,
                        },
                    )
                    if resp.status_code != 200:
                        last_err = f"{model_name} HTTP {resp.status_code}: {resp.text[:200]}"
                        continue
                    body = resp.json() if resp.text.strip() else None
                    choices = body.get("choices") if isinstance(body, dict) else None
                    if choices and isinstance(choices, list):
                        content = choices[0].get("message", {}).get("content")
                        if content:
                            parsed = extract_json_dict(content)
                            return parsed, model_name
                    last_err = f"{model_name} 返回空 choices"
                except Exception as exc:
                    last_err = f"{model_name} 异常: {exc}"

    raise RuntimeError(f"AI 推理失败: {last_err}")


@app.get("/")
def serve_dashboard():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/tasks")
def list_tasks():
    db = get_db()
    docs = (
        db.collection(COLLECTION_NAME)
        .order_by("created_ts", direction=firestore.Query.DESCENDING)
        .limit(20)
        .stream()
    )
    items = [d.to_dict() for d in docs]
    return {
        "ok": True,
        "project_id": PROJECT_ID,
        "topic": PUBSUB_TOPIC,
        "gateway_instance": INSTANCE_ID,
        "has_secret_key": bool(os.environ.get("DEEPSEEK_API_KEY") or os.environ.get("GEMINI_API_KEY")),
        "tasks": items,
    }


@app.post("/api/enqueue-batch")
def enqueue_batch(body: BatchEnqueueRequest):
    """
    【生产者 Producer】：只负责把任务急速扔进 Cloud Pub/Sub 管道并在 Firestore 登记 QUEUED，
    不等大模型思考，几十毫秒立即返回给前端（削峰填谷核心原理）！
    """
    clean_list = [x.strip() for x in body.inquiries if x.strip()][:10]
    if not clean_list:
        raise HTTPException(status_code=400, detail="请至少提供 1 条询盘内容")

    t0 = time.perf_counter()
    db = get_db()
    publisher = get_publisher()
    topic_path = publisher.topic_path(PROJECT_ID, PUBSUB_TOPIC)

    batch = db.batch()
    futures = []
    now_ts = time.time()

    for idx, text in enumerate(clean_list):
        task_id = f"task-{int(now_ts * 1000)}-{idx + 1}"
        doc_ref = db.collection(COLLECTION_NAME).document(task_id)
        batch.set(
            doc_ref,
            {
                "task_id": task_id,
                "inquiry": text,
                "status": "QUEUED",
                "attempt_count": 0,
                "simulate_first_crash": body.simulate_first_crash,
                "self_healed": False,
                "worker_instance": "等待 Pub/Sub 分配实例...",
                "tier": "",
                "summary_cn": "",
                "reply_en": "",
                "model_used": "",
                "last_error": "",
                "created_ts": now_ts + idx * 0.001,
                "process_ms": 0,
            },
        )
        msg_bytes = json.dumps({"task_id": task_id}).encode("utf-8")
        futures.append(publisher.publish(topic_path, data=msg_bytes))

    batch.commit()
    try:
        for f in futures:
            f.result(timeout=10)
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"投递至 Cloud Pub/Sub 主题 '{PUBSUB_TOPIC}' 失败（请确认第 3 关已创建该 Topic）: {exc}",
        ) from exc

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "ok": True,
        "queued_count": len(clean_list),
        "enqueue_elapsed_ms": elapsed_ms,
        "producer_instance": INSTANCE_ID,
    }


@app.post("/pubsub/worker")
async def pubsub_push_worker(request: Request):
    """
    【无服务器消费者 Worker】：
    接收 Cloud Pub/Sub Push 订阅推送来的 Base64 消息包：
    - 返回 HTTP 200 代表 ACK（确认消费成功，消息出队）；
    - 返回 HTTP 500 代表 NACK（处理失败，Pub/Sub 会自动保留消息并在数秒后重新投递，实现故障自愈！）。
    """
    envelope = await request.json()
    msg = envelope.get("message") if isinstance(envelope, dict) else None
    if not msg or "data" not in msg:
        raise HTTPException(status_code=400, detail="无效的 Pub/Sub Push 消息格式")

    payload = json.loads(base64.b64decode(msg["data"]).decode("utf-8"))
    task_id = payload.get("task_id", "")
    if not task_id:
        return {"ack": True}

    db = get_db()
    doc_ref = db.collection(COLLECTION_NAME).document(task_id)
    snap = doc_ref.get()
    if not snap.exists:
        return {"ack": True}

    task = snap.to_dict()
    if task.get("status") == "COMPLETED":
        # 幂等保护：若已成功处理过则直接 ACK，防止重复消费
        return {"ack": True, "duplicate_ignored": True}

    attempt = int(task.get("attempt_count", 0)) + 1
    t0 = time.perf_counter()

    doc_ref.update(
        {
            "status": "PROCESSING",
            "attempt_count": attempt,
            "worker_instance": INSTANCE_ID,
        }
    )

    # 【混沌工程实验开关】：故意在第 1 次投递时模拟崩溃返回 HTTP 500，测试 Pub/Sub 自动重投递故障自愈！
    if task.get("simulate_first_crash") and attempt == 1:
        doc_ref.update(
            {
                "status": "FAILED_RETRYING",
                "last_error": "第 1 次消费故意模拟 HTTP 500 崩溃 (NACK) -> 等待 Cloud Pub/Sub 自动重投递...",
            }
        )
        raise HTTPException(status_code=500, detail="Simulated first-attempt crash for Pub/Sub retry demo")

    try:
        ai_result, model_used = await analyze_inquiry_with_llm(task["inquiry"])
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        doc_ref.update(
            {
                "status": "COMPLETED",
                "tier": ai_result.get("tier", "A级常规询价"),
                "summary_cn": ai_result.get("summary_cn", ""),
                "reply_en": ai_result.get("reply_en", ""),
                "model_used": model_used,
                "process_ms": elapsed_ms,
                "self_healed": attempt > 1,
                "worker_instance": INSTANCE_ID,
                "last_error": "" if attempt == 1 else f"经第 {attempt} 次 Pub/Sub 自动重投递完成故障自愈！",
            }
        )
        return {"ack": True, "task_id": task_id, "attempt": attempt}
    except Exception as exc:
        doc_ref.update(
            {
                "status": "FAILED_RETRYING",
                "last_error": f"第 {attempt} 次执行异常: {exc}",
            }
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/clear")
def clear_tasks():
    db = get_db()
    docs = list(db.collection(COLLECTION_NAME).limit(50).stream())
    batch = db.batch()
    for d in docs:
        batch.delete(d.reference)
    batch.commit()
    return {"ok": True, "deleted": len(docs)}

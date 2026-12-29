# GCP Serverless 异步事件驱动 AI 流水线

基于 **Google Cloud Run + Cloud Pub/Sub + Firestore + Secret Manager** 构建的无服务器高并发异步询盘分级与自动回复系统。

## 核心架构内核

1. **无服务器弹性容器（Cloud Run）**：无需运维 Linux 虚拟机或配置 Caddy/Nginx HTTPS 证书。容器遵守 `$PORT` 监听契约，闲置时自动缩容至 **0 台（$0.00）**，突发流量来临时自动横向裂变多实例并行接单（前端可实时观测不同 `worker_instance` ID）。
2. **分布式异步消息队列（Cloud Pub/Sub）**：生产者接口 `/api/enqueue-batch` 仅负责将任务快速写入队列并秒回前端（削峰填谷）；Push 订阅将消息推送至 `/pubsub/worker`。返回 HTTP `200` 确认出队（ACK），返回 HTTP `500` 触发 NACK 与自动重投递（故障自愈）。
3. **无服务器共享状态（Firestore Native）**：多实例无状态容器通过 Firestore 实时共享任务状态（`QUEUED` / `PROCESSING` / `FAILED_RETRYING` / `COMPLETED`）与幂等去重校验。
4. **企业级密钥管理（Secret Manager）**：彻底告别服务器上明文存放 `.env` 文件，运行时由最小权限 IAM 服务账号从 Secret Manager 安全挂载 `DEEPSEEK_API_KEY`。

## 本地离线测试

```bash
python -m py_compile json_utils.py main.py test_pipeline.py
python test_pipeline.py
```

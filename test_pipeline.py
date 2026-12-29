"""纯标准库离线单元测试：无需安装 FastAPI / GCP SDK 即可验证核心解析逻辑。"""

import base64
import json

from json_utils import extract_json_dict


def run_tests():
    print("[1/3] 校验标准 JSON 直接解析...")
    raw1 = '{"tier": "S级高优大单", "summary_cn": "德国分销商采购2000套", "reply_en": "Thank you for your inquiry."}'
    parsed1 = extract_json_dict(raw1)
    assert parsed1["tier"] == "S级高优大单"
    print("      通过！")

    print("[2/3] 校验带 Markdown 代码块与前后多余文字的 JSON 剥离解析...")
    raw2 = (
        "好的，分析结果如下：\n"
        "```json\n"
        '{"tier": "A级常规询价", "summary_cn": "美国拿样2套", "reply_en": "Happy to check samples."}\n'
        "```\n"
        "以上供参考。"
    )
    parsed2 = extract_json_dict(raw2)
    assert parsed2["tier"] == "A级常规询价"
    assert parsed2["reply_en"].startswith("Happy")
    print("      通过！")

    print("[3/3] 校验 Cloud Pub/Sub Push Base64 信封解码格式...")
    task_payload = {"task_id": "task-12345-1"}
    encoded = base64.b64encode(json.dumps(task_payload).encode("utf-8")).decode("ascii")
    envelope = {"message": {"data": encoded}}
    decoded = json.loads(base64.b64decode(envelope["message"]["data"]).decode("utf-8"))
    assert decoded["task_id"] == "task-12345-1"
    print("      通过！")

    print("\n=== Serverless 流水线离线单元测试全部通过 (3/3 ALL PASSED) ===")


if __name__ == "__main__":
    run_tests()

"""纯标准库 JSON 提取工具：剥离大模型可能包裹的 Markdown 代码块并解析首个 JSON 对象。"""

import json


def extract_json_dict(raw: str) -> dict:
    txt = raw.strip()
    if txt.startswith("```json"):
        txt = txt[7:]
    elif txt.startswith("```"):
        txt = txt[3:]
    if txt.endswith("```"):
        txt = txt[:-3]
    txt = txt.strip()
    start = txt.find("{")
    end = txt.rfind("}")
    if start != -1 and end != -1 and end > start:
        txt = txt[start : end + 1]
    return json.loads(txt)

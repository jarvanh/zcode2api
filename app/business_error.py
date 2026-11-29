"""上游「HTTP 200 承载业务错误」的统一识别。

2026-10-30/31 线上实证（Plan 通道）：额度与风控类拒绝经常**不是** 4xx，而是
HTTP 200 + `application/json` + `{"code":1005,"msg":"exceed quota limit"}`。
不识别有三个后果：

1. messages：错误体当正文透传给客户端（「200 但没有 message」），成功分支还会
   洗掉 risk_strikes / 冷却 / last_error，把仍在标记期的号拉回 ACTIVE；
2. billing 全家桶：业务失败被当成空数据写库，把 quota 快照 / plans 洗空；
3. 告警与指标全绿，问题只能靠人肉盯。

判定口径（唯一一处）：合法响应一定带业务形状（messages 有 `type`/`content`，
billing 有 `data` 或 `code` 为 0/200）；因此「无业务形状 + code 是非 0/200 的
整数」即业务错误。带 type/content 的一律不判错，避免误杀正常响应。
"""

from __future__ import annotations

# ── 版本拒绝空信封（magpie 0.1.74 / plugins#1639）──────────────────────────
# ZCode 对「已不再服务的客户端版本」回 HTTP 200 + {"code":0,"msg":"","logid":"…"}：
# 既无错误也无内容、无帧。它既不是业务错误码（code=0），也不是 message 形状，
# 旧实现按 502 上游异常重试并冷却账号——但换号/重试都无用，这是版本问题，应回
# 400 并把「版本过旧」讲给客户端。判定与 magpie refusedEnvelope 逐条对齐：
# 体积 ≤1KB、JSON 对象、code 为 0（数字 0 或字符串 "0"）、msg 为空，且不含任何
# 内容/错误键（有内容的 200 一定带其中之一）。
_ENVELOPE_CONTENT_KEYS = (
    "data", "error", "content", "choices", "result", "usage", "parts", "candidates",
)


def refused_envelope(payload: object, size: int | None = None) -> bool:
    """HTTP 200 的 body 是否是「版本拒绝」空信封（上游拒服务当前客户端版本）。"""
    if size is not None and size > 1024:
        return False
    if not isinstance(payload, dict):
        return False
    if str(payload.get("code", "")) != "0" or payload.get("msg"):
        return False
    return not any(key in payload for key in _ENVELOPE_CONTENT_KEYS)


def business_code(payload: object) -> int | None:
    """返回 HTTP 200 响应里承载的业务错误码；不是业务错误则 None。"""
    if not isinstance(payload, dict):
        return None
    if "type" in payload or "content" in payload:
        return None  # messages 正常响应形状
    code = payload.get("code")
    if isinstance(code, bool) or not isinstance(code, int):
        return None
    return None if code in (0, 200) else code

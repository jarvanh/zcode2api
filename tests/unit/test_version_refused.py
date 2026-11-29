"""版本拒绝空信封判定（magpie 0.1.74 / plugins#1639）的单元回归。

上游对「已不再服务的客户端版本」回 HTTP 200 + {"code":0,"msg":"","logid":"…"}：
没有 error、没有内容、没有帧。判定必须窄：只有 code=0 且 msg 空、且不含任何
内容/错误键时才成立，避免把正常响应（哪怕极小）误判成版本拒绝。
"""

from __future__ import annotations

import pytest

from app.business_error import refused_envelope


class TestRefusedEnvelope:
    def test_logid_only_envelope_is_refused(self):
        """线上实测形态：只有 code/msg/logid 三个键。"""
        assert refused_envelope({"code": 0, "msg": "", "logid": "20261127163425af1ce30230afbf06c676"})

    def test_string_zero_code_accepted(self):
        """magpie 用 String(code) 比较：字符串 "0" 同样算。"""
        assert refused_envelope({"code": "0", "msg": "", "logid": "x"})

    @pytest.mark.parametrize("key", ["data", "error", "content", "choices", "result", "usage", "parts", "candidates"])
    def test_any_content_key_is_not_refused(self, key):
        """带任一内容/错误键 = 有回答，不是空信封（哪怕值为空）。"""
        assert not refused_envelope({"code": 0, "msg": "", key: {}})

    def test_nonempty_msg_is_not_refused(self):
        assert not refused_envelope({"code": 0, "msg": "ok", "logid": "x"})

    def test_nonzero_code_is_not_refused(self):
        assert not refused_envelope({"code": 1005, "msg": "", "logid": "x"})

    def test_missing_code_is_not_refused(self):
        assert not refused_envelope({"msg": "", "logid": "x"})

    def test_non_dict_is_not_refused(self):
        assert not refused_envelope([])
        assert not refused_envelope("text")
        assert not refused_envelope(None)

    def test_oversize_body_is_not_refused(self):
        """magpie 同款体积门：>1KB 的 body 不按空信封处理（正常响应兜底）。"""
        payload = {"code": 0, "msg": "", "logid": "x"}
        assert refused_envelope(payload, size=1025) is False
        assert refused_envelope(payload, size=1024) is True

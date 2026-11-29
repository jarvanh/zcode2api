"""GW-010 上游错误处理策略（2026-09-05 3012/429 事件后定稿，参数见 settings）：

  - 429 频控：账号**不冷却**，原地等待重试（默认 5 次；上游 Retry-After 优先、
    封顶 RETRY_429_WAIT_MAX），耗尽后换下一个账号，账号保持可用
  - 5xx 等一般错误：重试（默认 3 次），耗尽后账号冷却 COOLING_SECONDS 并换号
  - 3012/405「unusual activity」：指数退避冷却（base 900s × 2^(strikes-1)，封顶 24h）；
    累计 4 次升级为 DISABLED（人工确认恢复），避免持续向上游产生流量
  - 冷却期内零上游流量：monitor 跳过、后台手动路径跳过、验证码池关门
  - 2026-10-25 防放大器（两账号确认制）：窗口内两个不同账号连中风控 →
    确认频道级波次，全池暂停（新请求快速 503 不试探、指数延长）；
    Plan 通道成功解除，API Key 回退成功不算（见 TestRiskWavePause）
"""

from __future__ import annotations

import asyncio
import time

import pytest

from app import settings
from app.models import Status

ADMIN_AUTH = {"Authorization": "Bearer zcode"}  # 默认后台密钥

_RISK_JWT = "hR.eyJzdWIiOiJyIn0.sig"
_GOOD_JWT = "hG.eyJzdWIiOiJnIn0.sig"

_MSG_BODY = {"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]}


def _set_cooling(acc, seconds: float = 600.0) -> None:
    """直接置冷却态（5xx 耗尽 / 连接失败走的就是这条路）。"""
    acc.status = Status.COOLING
    acc.cooling_until = time.time() + seconds


@pytest.mark.integration
class TestRiskWavePause:
    """2026-10-25 防风控放大器（两账号确认制）：

    上游 405 波次是频道级封锁（官方客户端同拦，zai-org/feedback #716/#1185），
    窗口内换号必然同样 405，只会挨个烧 strike（08:41 实测单请求烧 3 号至禁用）。
    窗口内两个不同账号连中风控即确认波次 → 全池暂停（新请求快速 503 不试探、
    指数延长）；单账号命中不牵连池内 failover；Plan 通道成功解除，Key 回退不算。
    """

    async def test_two_account_risk_confirms_wave_and_fails_fast(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        seed_account(fresh_app, _RISK_JWT, name="w-a")
        b_jwt = "hWB.eyJzdWIiOiJ3YiJ9.sig"
        c_jwt = "hWC.eyJzdWIiOiJ3YyJ9.sig"
        seed_account(fresh_app, b_jwt, name="w-b")
        seed_account(fresh_app, c_jwt, name="w-c")
        # 轮转顺序不预设（select 跳号后指向不可控）：三号全命中，断言「烧 2 存 1」
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]
        mock.state.sequences[b_jwt[:16]] = ["risk_control_3012"]
        mock.state.sequences[c_jwt[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        assert res.json()["error"]["type"] == "risk_wave_paused"
        accounts = fresh_app.list_accounts("zai")
        strikes = sorted(x.risk_strikes for x in accounts)
        assert strikes == [0, 1, 1]  # 波次首请求最多烧 2 次，第 3 号未被试探
        assert gw._risk_wave_paused("zai") is True

    async def test_wave_pause_blocks_next_request_without_probe(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        seed_account(fresh_app, _RISK_JWT, name="w-a")
        b_jwt = "hWB.eyJzdWIiOiJ3YiJ9.sig"
        c_jwt = "hWC.eyJzdWIiOiJ3YyJ9.sig"
        seed_account(fresh_app, b_jwt, name="w-b")
        seed_account(fresh_app, c_jwt, name="w-c")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]
        mock.state.sequences[b_jwt[:16]] = ["risk_control_3012"]
        mock.state.sequences[c_jwt[:16]] = ["risk_control_3012"]
        first = await client.post("/v1/messages", json=_MSG_BODY)
        assert first.status_code == 503

        before = len(mock.state.calls)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        assert res.json()["error"]["type"] == "risk_wave_paused"
        assert len(mock.state.calls) == before  # 暂停期零上游流量
        assert sum(x.risk_strikes for x in fresh_app.list_accounts("zai")) == 2

    async def test_single_account_risk_keeps_failover_and_no_pause(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        seed_account(fresh_app, _RISK_JWT, name="w-a")
        seed_account(fresh_app, _GOOD_JWT, name="w-good")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200  # B 正常接住（既有 failover 语义不变）
        assert gw._risk_wave_paused("zai") is False  # 单账号命中不牵连池

    async def test_wave_reconfirm_after_expiry_extends_pause(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        seed_account(fresh_app, _RISK_JWT, name="w-a")
        b_jwt = "hWB.eyJzdWIiOiJ3YiJ9.sig"
        c_jwt = "hWC.eyJzdWIiOiJ3YyJ9.sig"
        seed_account(fresh_app, b_jwt, name="w-b")
        seed_account(fresh_app, c_jwt, name="w-c")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]
        mock.state.sequences[b_jwt[:16]] = ["risk_control_3012"]
        mock.state.sequences[c_jwt[:16]] = ["risk_control_3012"]

        first = await client.post("/v1/messages", json=_MSG_BODY)  # 首请求两号连中 → level 1
        assert first.status_code == 503
        # 模拟暂停到期但命中记忆仍在 → 下一发试探到剩余唯一可选号再连中 → level 2
        gw._risk_wave_until["zai"] = time.time() - 1
        second = await client.post("/v1/messages", json=_MSG_BODY)
        assert second.status_code == 503
        assert gw._risk_wave_level["zai"] == 2
        remaining = gw._risk_wave_until_for("zai") - time.time()
        assert 170 < remaining <= 180  # 90 × 2 指数延长
        assert sum(x.risk_strikes for x in fresh_app.list_accounts("zai")) == 3  # 每轮试探只烧 1 次

    async def test_plan_success_clears_wave_state(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        seed_account(fresh_app, _GOOD_JWT, name="w-good")
        # 预置：暂停已到期 + 命中记忆残留（真实时序：暂停到期后的试探请求）
        gw._risk_wave_until["zai"] = time.time() - 1
        gw._risk_wave_hit["zai"] = ("stale-id", time.time() - 30)
        gw._risk_wave_level["zai"] = 1

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        assert gw._risk_wave_hit.get("zai") is None  # Plan 成功清空命中记忆
        assert gw._risk_wave_level.get("zai") is None

    async def test_key_fallback_success_does_not_clear_wave_memory(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="w-key")
        acc.api_key = "sk-wave-aaaa"  # 纯 ASCII：key 会进 HTTP 头，非 ASCII 会 500
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200  # Key 回退接住
        hit = gw._risk_wave_hit.get("zai")
        assert hit is not None and hit[0] == acc.id  # 记忆保留（Key 成功 ≠ Plan 解封）
        assert gw._risk_wave_paused("zai") is False  # 单账号命中未确认波次


@pytest.mark.integration
class TestRiskControlBan:
    async def test_invalid_jwt_falls_back_to_apikey(self, gateway_client, fresh_app):
        """JWT 已失效但同账号有 API Key 时走回退通道，不再 503。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        jwt = "hF.eyJzdWIiOiJmIn0.sig"
        acc = seed_account(fresh_app, jwt, name="a-fb")
        acc.api_key = "sk-fallback-key-aaaa"
        acc.status = Status.INVALID
        acc.last_error = "鉴权失败 HTTP 401"
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        paths = [c[1] for c in mock.state.calls[before:] if c[1].endswith("/messages")]
        assert any(p == "/api/anthropic/v1/messages" for p in paths)
        assert not any("zcode-plan" in p for p in paths)
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.INVALID  # Key 成功不得把废 JWT 洗成 active

    async def test_invalid_jwt_key_5xx_does_not_revive_plan(self, gateway_client, fresh_app, monkeypatch):
        """废 JWT 走 Key 后 5xx 耗尽，不得把 status 洗成 cooling（否则冷却结束会重打 Plan）。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_5XX_TIMES", 1)
        monkeypatch.setattr(settings, "RETRY_5XX_WAIT", 0)
        jwt = "hF.eyJzdWIiOiJmIn0.sig"
        key = "sk-fallback-5xx-aaaa"
        acc = seed_account(fresh_app, jwt, name="a-fb-5xx")
        acc.api_key = key
        acc.status = Status.INVALID
        acc.last_error = "鉴权失败 HTTP 401"
        fresh_app.update_account(acc)
        mock.state.sequences[key[:16]] = ["server_error"]

        before = len(mock.state.calls)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.INVALID
        assert after.uses_plan_channel() is False
        assert after.allows_billing() is False
        paths = [c[1] for c in mock.state.calls[before:] if c[1].endswith("/messages")]
        assert not any("zcode-plan" in p for p in paths)

    async def test_invalid_jwt_key_connect_fail_does_not_revive_plan(self, gateway_client, fresh_app):
        """废 JWT 走 Key 后连接失败，不得洗成 cooling。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        jwt = "hF.eyJzdWIiOiJmIn0.sig"
        key = "sk-fallback-conn-bbbb"
        acc = seed_account(fresh_app, jwt, name="a-fb-conn")
        acc.api_key = key
        acc.status = Status.INVALID
        acc.last_error = "鉴权失败 HTTP 401"
        fresh_app.update_account(acc)
        mock.state.sequences[key[:16]] = ["connect_fail_first"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.INVALID
        assert after.uses_plan_channel() is False

    async def test_plan_401_then_key_401_does_not_loop(self, gateway_client, fresh_app):
        """Plan 401 切 Key 后 Key 再 401：换号，不得同账号死循环。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        jwt = "hF.eyJzdWIiOiJmIn0.sig"
        key = "sk-fallback-401-cccc"
        acc = seed_account(fresh_app, jwt, name="a-fb-401")
        acc.api_key = key
        fresh_app.update_account(acc)
        mock.state.sequences[jwt[:16]] = ["auth_invalid"]
        mock.state.sequences[key[:16]] = ["auth_invalid"]

        before = len(mock.state.calls)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.INVALID
        paths = [c[1] for c in mock.state.calls[before:] if c[1].endswith("/messages")]
        assert paths.count("/api/v1/zcode-plan/anthropic/v1/messages") == 1
        assert paths.count("/api/anthropic/v1/messages") == 1

    async def test_3012_falls_back_to_apikey_same_request(self, gateway_client, fresh_app):
        """真风控后进入冷却，同一次请求切 API Key 回退，不 503。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk-fb")
        acc.api_key = "sk-risk-fallback-bbbb"
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        # lane 语义：风控只冷却 plan 腿，整号状态位不动（Key 回退腿照常服务）
        assert acc.status == Status.ACTIVE
        assert acc.is_cooling() is False
        assert acc.risk_strikes == 1  # 整号计数保留作审计展示
        assert (acc.risk_lane_cooling.get("plan:glm-5.4") or 0) > time.time()
        assert acc.is_selectable() is True  # Key 回退腿仍可被选中
        paths = [c[1] for c in mock.state.calls if c[1].endswith("/messages")]
        assert "/api/v1/zcode-plan/anthropic/v1/messages" in paths
        assert "/api/anthropic/v1/messages" in paths

    async def test_pure_apikey_3012_not_selectable(self, gateway_client, fresh_app):
        """纯 API Key 账号 3012 后进入冷却，冷却中不可选。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        key = "sk-pure-risk-key-xxxx"
        acc = seed_account(fresh_app, key, name="a-pure-key")
        mock.state.sequences[key[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.COOLING
        assert after.risk_strikes == 1
        assert after.is_selectable() is False
        assert fresh_app.select("zai") is None

    async def test_biz_3012_cools_account_and_switches(self, gateway_client, fresh_app):
        """HTTP 200 内嵌业务码 3012：账号指数退避冷却，请求换下一号成功。

        原实现此路径误调不存在的 Account.ban_for_risk → AttributeError 500、
        账号不冷却不换号（2026-10-07 审查实锤）；修复后与 405 形态同处置。
        """
        client, mock = gateway_client
        from tests.conftest import seed_account

        risky = seed_account(fresh_app, _RISK_JWT, name="a-biz-risk")
        good = seed_account(fresh_app, _GOOD_JWT, name="a-biz-good")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_biz_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200  # 由 good 账号接住
        assert res.json()["content"][0]["text"] == "Hello from mock upstream"

        after = fresh_app.find("zai", risky.id)
        assert after.status == Status.COOLING  # 不是 500，也不是跳过冷却
        assert after.risk_strikes == 1
        assert after.is_selectable() is False
        assert after.last_error is not None and "业务码 3012" in after.last_error
        good_after = fresh_app.find("zai", good.id)
        assert good_after.status == Status.ACTIVE

    async def test_biz_3012_falls_back_to_apikey_same_request(self, gateway_client, fresh_app):
        """HTTP 200 内嵌业务码 3012：同请求切 API Key 回退，不 503（与 405 同形）。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-biz-risk-fb")
        acc.api_key = "sk-biz-risk-fallback"
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_biz_3012"]

        before = len(mock.state.calls)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        after = fresh_app.find("zai", acc.id)
        # lane 语义：业务码 3012 与 HTTP 405 同形，只冷却 plan 腿
        assert after.status == Status.ACTIVE
        assert after.risk_strikes == 1
        assert (after.risk_lane_cooling.get("plan:glm-5.4") or 0) > time.time()
        paths = [c[1] for c in mock.state.calls[before:] if c[1].endswith("/messages")]
        assert "/api/v1/zcode-plan/anthropic/v1/messages" in paths
        assert "/api/anthropic/v1/messages" in paths

    async def test_pure_apikey_401_marked_invalid(self, gateway_client, fresh_app):
        """纯 API Key 401 应标 INVALID，避免死 Key 永远轮询。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        key = "sk-pure-dead-key-yyyy"
        acc = seed_account(fresh_app, key, name="a-pure-401")
        mock.state.sequences[key[:16]] = ["auth_invalid"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.INVALID
        assert after.is_selectable() is False

    async def test_3012_bans_account_and_fails_over(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        seed_account(fresh_app, _RISK_JWT, name="a-risk")
        seed_account(fresh_app, _GOOD_JWT, name="b-good")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200  # B 正常服务

        accounts = {a.name: a for a in fresh_app.list_accounts("zai")}
        risk = accounts["a-risk"]
        # 无回退腿的 JWT 号：plan 腿被拦 = 全部服务通道冷却 → 整号退化 COOLING
        #（到期自愈，不等人工），冷却时长 = lane 首罚 900s
        assert risk.status == Status.COOLING
        assert risk.enabled is True
        assert risk.risk_strikes == 1
        assert risk.cooling_until is not None
        assert 175 < risk.cooling_until - time.time() <= 185  # ≈ 180s
        assert "命中风控" in (risk.last_error or "")
        assert "plan:glm-5.4" in (risk.last_error or "")
        assert risk.is_selectable() is False
        assert risk.is_cooling() is True  # 冷却中有恢复倒计时
        assert (risk.risk_lane_cooling.get("plan:glm-5.4") or 0) > time.time()

    async def test_fallback_5xx_preserves_risk_cooldown(self, gateway_client, fresh_app, monkeypatch):
        """风控冷却中回退 Key 5xx 耗尽：不得用 300s 普通冷却覆盖 900s 风控退避
        （gateway 5xx 分支的 is_cooling() 守卫）。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_5XX_TIMES", 1)
        monkeypatch.setattr(settings, "RETRY_5XX_WAIT", 0)
        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk-5xx")
        acc.api_key = "sk-risk-5xx-fb"
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]
        mock.state.sequences["sk-risk-5xx-fb"[:16]] = ["server_error"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 回退通道也 5xx 耗尽
        # lane 退避在场：300s 普通冷却不得覆盖（status 保持 ACTIVE —— Key 腿
        # 失败不代表 plan 腿死亡，整号未降级）
        assert acc.status == Status.ACTIVE
        assert acc.cooling_until is None
        assert "命中风控" in (acc.last_error or "")
        assert "5xx" not in (acc.last_error or "")
        assert acc.risk_strikes == 1
        assert (acc.risk_lane_cooling.get("plan:glm-5.4") or 0) > time.time()

    async def test_risk_disable_auto_rotates_fingerprint(self, gateway_client, fresh_app, monkeypatch):
        """风控升级禁用时自动换发设备指纹（2.6.8：「风控后换设备重生」自动化），
        重新启用时即全新身份；RISK_AUTO_ROTATE=False 关闭。"""
        client, mock = gateway_client
        from app.fingerprint import profile_for
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RISK_LANE_SCOPED", False)  # 旧整号曲线路径
        monkeypatch.setattr(settings, "RISK_BAN_STRIKES", 1)
        acc = seed_account(fresh_app, _RISK_JWT, name="a-rot")
        old_mid = profile_for(acc).device_mid
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 唯一账号被禁用
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.DISABLED
        assert profile_for(after).device_mid != old_mid  # 已换发全新设备

    async def test_risk_disable_auto_rotate_can_be_disabled(self, gateway_client, fresh_app, monkeypatch):
        client, mock = gateway_client
        from app.fingerprint import profile_for
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RISK_LANE_SCOPED", False)  # 旧整号曲线路径
        monkeypatch.setattr(settings, "RISK_BAN_STRIKES", 1)
        monkeypatch.setattr(settings, "RISK_AUTO_ROTATE", False)
        acc = seed_account(fresh_app, _RISK_JWT, name="a-norot")
        old_mid = profile_for(acc).device_mid
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.DISABLED
        assert profile_for(after).device_mid == old_mid  # 未换发

    async def test_ban_recoverable_by_manual_enable(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 唯一账号被冷却 → 不空转
        assert acc.status == Status.COOLING

        fresh_app.set_enabled("zai", acc.id, True)  # 人工确认恢复后启用
        assert acc.status == Status.ACTIVE
        assert acc.is_selectable() is True
        # 人工启用 = 确认恢复：清 strikes 与 lane，断「一发即再封」循环（P3）
        assert acc.risk_strikes == 0
        assert acc.risk_lane_cooling == {}

        mock.state.sequences[_RISK_JWT[:16]] = ["ok"]
        res2 = await client.post("/v1/messages", json=_MSG_BODY)
        assert res2.status_code == 200

    async def test_repeated_bans_accumulate(self, gateway_client, fresh_app):
        """同一衰减窗口内连续命中：lane strikes 累积（1→2），第 2 次仍冷却非长冷。

        人工启用会清 strikes（新契约，P3）——累积前提是窗口内连续命中，
        故直接等 lane 到期后再触发第二次，不经启用循环。
        """
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        await client.post("/v1/messages", json=_MSG_BODY)
        assert acc.risk_strikes == 1
        assert acc.risk_lane_strikes["plan:glm-5.4"] == 1
        # 模拟 lane 冷却到期后再次命中（不经人工启用，保留累积语义）
        acc.cooling_until = time.time() - 1
        acc.risk_lane_cooling["plan:glm-5.4"] = time.time() - 1
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]
        await client.post("/v1/messages", json=_MSG_BODY)
        assert acc.risk_strikes == 2
        assert acc.risk_lane_strikes["plan:glm-5.4"] == 2
        assert "第 2 次" in (acc.last_error or "")
        assert "指数退避" not in (acc.last_error or "")  # lane 曲线无整号退避文案@pytest.mark.integration
class TestRiskLaneScoped:
    """lane-scoped 风控（2026-10-29 整改）的行为面：

    - 命中只冷却被打通道（lane_key = channel:model），整号状态位不动；
    - 无回退腿号全通道冷却 → 整号退化 COOLING，到期自愈不等人工；
    - 存量「风控封禁」DISABLED 启动迁移为 plan lane 有界冷却；
    - plan-lane 探测轮在冷却尾段主动验证，200 即清 lane。
    """

    async def test_lane_expiry_self_heals_without_manual_action(self, gateway_client, fresh_app):
        """lane 到期自动回轮询：无需人工 enable（旧 DISABLED 语义的核心差异）。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-lane")
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 唯一号被打：无回退腿 → 全通道退化 COOLING
        assert acc.status == Status.COOLING
        assert acc.is_selectable(model="GLM-5.2") is False

        # lane 到期：自动回轮询，无需任何人工动作
        acc.cooling_until = time.time() - 1
        acc.risk_lane_cooling["plan:glm-5.4"] = time.time() - 1
        fresh_app.update_account(acc)
        assert acc.is_selectable(model="GLM-5.2") is True

        mock.state.sequences[_RISK_JWT[:16]] = ["ok"]
        res2 = await client.post("/v1/messages", json=_MSG_BODY)
        assert res2.status_code == 200

    async def test_legacy_ban_migrates_to_lane_cooling_on_load(self, gateway_client, fresh_app):
        """存量「风控封禁」DISABLED 在 Store 装载时迁移为 plan lane 有界冷却。"""
        from app.store import Store
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-mig")
        acc.status = Status.DISABLED
        acc.enabled = True
        acc.risk_strikes = 4
        acc.last_risk_at = time.time() - 3600
        acc.last_error = ("风控封禁 (3012/unusual activity) HTTP 405，"
                          "确认恢复后请在后台手动启用（第 4 次）")
        fresh_app.update_account(acc)

        reloaded = Store()  # 迁移发生在装载期：重开一个 Store 读同一份 tmp 库
        mig = reloaded.find("zai", acc.id)
        assert mig.status == Status.ACTIVE
        until = mig.risk_lane_cooling.get("plan:-")
        assert until and 175 < until - time.time() <= 185  # 600s−已过1h<0 → 兜底 180s
        assert mig.is_selectable(model="GLM-5.2") is False  # plan lane 冷却中

    async def test_probe_round_clears_tail_lane(self, gateway_client, fresh_app, monkeypatch,
                                                stub_captcha):
        """plan-lane 探测轮：尾段 lane 主动验证，200 即清 lane（修 P5 自愈）。

        gateway_client 自带 mock 上游与验证码桩：探测请求打 mock（"ok" 序列），
        绝不触真网。_probe_one 运行期 from .captcha import captcha_manager，
        需补 patch captcha 模块属性（gateway_client 只 patch 了 gateway/claim）。
        """
        from app import captcha as captcha_module
        from app.quota import risk_lane_probe
        from tests.conftest import seed_account

        client, mock = gateway_client
        monkeypatch.setattr(captcha_module, "captcha_manager", stub_captcha)
        acc = seed_account(fresh_app, _RISK_JWT, name="a-probe")
        acc.risk_lane_cooling["plan:glm-5.4"] = time.time() + 30  # 尾段（window=300）
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["ok"]

        n = await risk_lane_probe._round()
        assert n == 1
        after = fresh_app.find("zai", acc.id)
        assert "plan:glm-5.4" not in after.risk_lane_cooling


@pytest.mark.integration
class Test429Retry:
    """429 不进冷却：原地重试，耗尽后换号且账号保持可用。"""

    async def test_429_retries_then_fails_over_account_stays_active(
        self, gateway_client, fresh_app, monkeypatch
    ):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_429_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_429_WAIT", 0)
        monkeypatch.setattr(gw, "_parse_retry_after", lambda _: None)  # mock 自带 30s，屏蔽掉免睡
        acc = seed_account(fresh_app, _RISK_JWT, name="a-429")
        mock.state.sequences[_RISK_JWT[:16]] = ["rate_limited"]

        bind = _RISK_JWT[:16]
        before = mock.state.counters.get(bind, 0)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 重试耗尽且无其它账号
        # 上游被调 1 + 2 次重试 = 3
        assert mock.state.counters.get(bind, 0) - before == 3
        # 账号保持可用：未冷却、未计封禁
        acc = fresh_app.list_accounts("zai")[0]
        assert acc.status == Status.ACTIVE
        assert acc.cooling_until is None
        assert acc.risk_strikes == 0
        assert acc.is_selectable() is True

    async def test_429_retry_then_success(self, gateway_client, fresh_app, monkeypatch):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_429_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_429_WAIT", 0)
        monkeypatch.setattr(gw, "_parse_retry_after", lambda _: None)
        seed_account(fresh_app, _RISK_JWT, name="a-429")
        mock.state.sequences[_RISK_JWT[:16]] = ["rate_limited", "ok"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200  # 第 1 次重试即成功
        acc = fresh_app.list_accounts("zai")[0]
        assert acc.use_count == 1

    async def test_plan_429_exhausted_falls_back_to_key_budget(self, gateway_client, fresh_app, monkeypatch):
        """Plan 通道 429 烧完预算后，回退 Key 通道应有自己的独立预算，
        不得直接换号把回退饿死（每次请求两通道各享 RETRY_429_TIMES 次重试）。"""
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_429_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_429_WAIT", 0)
        monkeypatch.setattr(gw, "_parse_retry_after", lambda _: None)

        jwt = "h4.eyJzdWIiOiI0In0.sig"
        key = "sk-fallback-429-dddd"
        acc = seed_account(fresh_app, jwt, name="a-429-fb")
        acc.api_key = key
        fresh_app.update_account(acc)
        mock.state.sequences[jwt[:16]] = ["rate_limited"]
        mock.state.sequences[key[:16]] = ["rate_limited"]

        bind_jwt, bind_key = jwt[:16], key[:16]
        before_jwt = mock.state.counters.get(bind_jwt, 0)
        before_key = mock.state.counters.get(bind_key, 0)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        # 两通道各 1 + 2 次重试 = 各 3 次打到上游后才换号 → 503（唯一账号）
        assert res.status_code == 503
        assert mock.state.counters.get(bind_jwt, 0) - before_jwt == 3
        assert mock.state.counters.get(bind_key, 0) - before_key == 3
        # 429 不是账号故障：通道状态不得被污染
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.ACTIVE
        assert acc.status == Status.ACTIVE

    async def test_429_with_quota_body_is_not_exhausted(self, gateway_client, fresh_app, monkeypatch):
        """线上 2026-09-13：429 body 带 quota/额度等关键词，被 _is_exhausted
        关键词分支抢先判成「额度用完」→ 账号被误标 EXHAUSTED 踢出轮换。
        429 必须优先走频控重试路径，账号保持可用。"""
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_429_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_429_WAIT", 0)
        monkeypatch.setattr(gw, "_parse_retry_after", lambda _: None)
        seed_account(fresh_app, _RISK_JWT, name="a-429-quota-body")
        mock.state.sequences[_RISK_JWT[:16]] = ["rate_limited_quota_body"]

        bind = _RISK_JWT[:16]
        before = mock.state.counters.get(bind, 0)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503  # 重试耗尽且无其它账号
        assert mock.state.counters.get(bind, 0) - before == 3  # 1 + 2 次频控重试
        acc = fresh_app.list_accounts("zai")[0]
        assert acc.status == Status.ACTIVE  # 不得误标 EXHAUSTED
        assert acc.is_selectable() is True

    async def test_429_wait_uses_capped_retry_after(self, gateway_client, fresh_app, monkeypatch):
        client, mock = gateway_client
        from app.routes import gateway as gw
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_429_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_429_WAIT_MAX", 10)  # mock 带 retry-after: 30
        slept: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            slept.append(seconds)

        monkeypatch.setattr(gw, "_sleep", fake_sleep)
        seed_account(fresh_app, _RISK_JWT, name="a-429")
        mock.state.sequences[_RISK_JWT[:16]] = ["rate_limited"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        assert slept == [10, 10]  # Retry-After 30 被封顶采信为 10


@pytest.mark.integration
class Test5xxRetry:
    """5xx 等一般错误：重试，耗尽才进冷却。"""

    async def test_5xx_retries_then_cools(self, gateway_client, fresh_app, monkeypatch):
        client, mock = gateway_client
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_5XX_TIMES", 2)
        monkeypatch.setattr(settings, "RETRY_5XX_WAIT", 0)
        acc = seed_account(fresh_app, _RISK_JWT, name="a-5xx")
        mock.state.sequences[_RISK_JWT[:16]] = ["server_error"]

        bind = _RISK_JWT[:16]
        before = mock.state.counters.get(bind, 0)
        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        assert mock.state.counters.get(bind, 0) - before == 3  # 1 + 2 次重试
        acc = fresh_app.list_accounts("zai")[0]
        assert acc.status == Status.COOLING
        assert acc.cooling_until is not None
        assert 0 < acc.cooling_until - time.time() <= settings.COOLING_SECONDS
        assert "重试 2 次耗尽" in (acc.last_error or "")
        assert acc.risk_strikes == 0  # 5xx 不计风控封禁

    async def test_5xx_retry_then_success(self, gateway_client, fresh_app, monkeypatch):
        client, mock = gateway_client
        from tests.conftest import seed_account

        monkeypatch.setattr(settings, "RETRY_5XX_TIMES", 3)
        monkeypatch.setattr(settings, "RETRY_5XX_WAIT", 0)
        seed_account(fresh_app, _RISK_JWT, name="a-5xx")
        mock.state.sequences[_RISK_JWT[:16]] = ["server_error", "ok"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        acc = fresh_app.list_accounts("zai")[0]
        assert acc.status == Status.ACTIVE
        assert acc.cooling_until is None


@pytest.mark.integration
class TestCooldownBehavior:
    async def test_cooldown_blocks_selection_until_expiry(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk")
        _set_cooling(acc)

        assert acc.is_selectable() is False
        assert acc.is_cooling() is True

        acc.cooling_until = time.time() - 1
        assert acc.is_selectable() is True
        assert acc.is_cooling() is False

    async def test_success_resets_strikes_and_cleans_state(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _GOOD_JWT, name="a-good")
        acc.risk_strikes = 3
        acc.last_risk_at = time.time() - 60
        acc.status = Status.COOLING
        acc.cooling_until = time.time() - 1  # 已过期才可选；成功后应彻底清理
        acc.last_error = "风控封禁 (3012/unusual activity) HTTP 405，确认恢复后请在后台手动启用（第 3 次）"
        fresh_app.update_account(acc)

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 200
        after = fresh_app.list_accounts("zai")[0]
        assert after.risk_strikes == 0
        assert after.last_risk_at is None
        assert after.status == Status.ACTIVE
        assert after.last_error is None
        assert after.cooling_until is None

    async def test_quota_refresh_respects_active_cooldown(self, gateway_client, fresh_app):
        """冷却期内 monitor 不打 billing、fetch_quota 不提前解除冷却。"""
        from app import quota
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-risk")
        _set_cooling(acc)
        fresh_app.update_account(acc)

        # monitor 的账号筛选跳过冷却中账号
        selected = [a for a in fresh_app.list_accounts("zai")
                    if a.mode == "jwt" and a.allows_billing()]
        assert selected == []

        # fetch_quota 拿到额度恢复也不解除冷却（兜底分支）
        acc.quota = {}
        await quota.fetch_quota(acc)
        assert acc.status == Status.COOLING
        assert acc.is_cooling() is True

    async def test_fetch_quota_skips_invalid_and_risk_banned(self, gateway_client, fresh_app):
        """废 JWT / 风控封禁直调 fetch_quota 也不得打 billing、不得洗成 active。

        手动停用的好票例外（见 test_fetch_quota_allows_manually_disabled）：
        它要能刷新领到的新包，否则停用账号领了包面板也看不见。
        """
        from app import quota
        from tests.conftest import seed_account

        _client, mock = gateway_client
        acc = seed_account(fresh_app, _RISK_JWT, name="a-dead-q")
        acc.status = Status.INVALID
        acc.last_error = "鉴权失败 HTTP 401"
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await quota.fetch_quota(acc)
        assert "error" in res
        assert not [c for c in mock.state.calls[before:] if "/billing" in c[1]]
        assert acc.status == Status.INVALID

        # 风控 strikes 封禁：enabled=True + DISABLED，绝不能刷新
        acc.status = Status.DISABLED
        acc.enabled = True
        fresh_app.update_account(acc)
        before = len(mock.state.calls)
        res = await quota.fetch_quota(acc)
        assert "error" in res
        assert not [c for c in mock.state.calls[before:] if "/billing" in c[1]]
        assert acc.status == Status.DISABLED

    async def test_fetch_quota_allows_manually_disabled(self, gateway_client, fresh_app):
        """手动停用（enabled=False）的好票：领取后必须能刷新出新包读数。"""
        from app import quota
        from tests.conftest import seed_account

        _client, mock = gateway_client
        acc = seed_account(fresh_app, _RISK_JWT, name="a-off-q")
        acc.enabled = False
        acc.status = Status.DISABLED
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await quota.fetch_quota(acc)
        assert "billing" in res and "error" not in res
        assert [c for c in mock.state.calls[before:] if "/billing" in c[1]]
        assert acc.enabled is False, "刷新不得把停用账号重新启用"

    async def test_captcha_refill_gate_follows_account_state(self, fresh_app):
        """refill 门控：存在可选 jwt 账号才预热；全冷却/封禁（含重启后，状态已落库）关门。"""
        from app.captcha import CaptchaManager
        from tests.conftest import seed_account

        mgr = CaptchaManager()
        assert mgr._gate_open() is False  # 无账号不预热
        acc = seed_account(fresh_app, _RISK_JWT, name="a-gate")
        assert mgr._gate_open() is True

        _set_cooling(acc)
        fresh_app.update_account(acc)
        assert mgr._gate_open() is False  # 全冷却 → 关门

        acc.status = Status.DISABLED  # 风控封禁态
        acc.cooling_until = None
        fresh_app.update_account(acc)
        assert mgr._gate_open() is False  # 封禁同样关门

        acc.api_key = "sk-fallback-still-jwt-dead"
        acc.status = Status.INVALID
        fresh_app.update_account(acc)
        assert mgr._gate_open() is False  # JWT 失效即使有 Key 回退也不预热验证码

        acc.api_key = None
        acc.status = Status.EXHAUSTED
        acc.cooling_until = None
        fresh_app.update_account(acc)
        assert mgr._gate_open() is False  # 额度用完不可对话，不预热验证码


@pytest.mark.integration
class TestBillingRefreshDebounce:
    """成功对话后的计费刷新去抖：每条消息都刷 billing 是流量放大器（review P2）。"""

    async def test_success_refresh_debounced(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        seed_account(fresh_app, _GOOD_JWT, name="a-deb")
        body = {"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]}

        before = len(mock.state.calls)
        res1 = await client.post("/v1/messages", json=body)
        assert res1.status_code == 200
        await asyncio.sleep(0.3)  # 等 _safe_refresh 后台任务跑完
        first = len([c for c in mock.state.calls[before:] if "/billing" in c[1]])
        assert first >= 2  # 首刷发生（current+balance；usage 路径不含 /billing）

        res2 = await client.post("/v1/messages", json=body)
        assert res2.status_code == 200
        await asyncio.sleep(0.3)
        second = len([c for c in mock.state.calls[before:] if "/billing" in c[1]])
        assert second == first  # 60s 去抖窗口内不重刷

        # 去抖窗口过后（模拟时间流逝）恢复刷新
        for a in fresh_app.list_accounts("zai"):
            a.last_checked_at = time.time() - settings.BILLING_REFRESH_MIN_INTERVAL - 1
        res3 = await client.post("/v1/messages", json=body)
        assert res3.status_code == 200
        await asyncio.sleep(0.3)
        third = len([c for c in mock.state.calls[before:] if "/billing" in c[1]])
        assert third >= first + 2


@pytest.mark.integration
class TestAdminEndpointsRespectCooldown:
    """后台手动路径与 QuotaMonitor 同一不变量：冷却期零上游流量。"""

    async def test_refresh_all_skips_cooling(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-cool")
        _set_cooling(acc)
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await client.post("/admin/api/accounts/refresh",
                                json={"all": True}, headers=ADMIN_AUTH)
        assert res.status_code == 200
        body = res.json()
        assert body["count"] == 0
        assert body["skipped_cooling"] == 1
        assert not [c for c in mock.state.calls[before:] if "/billing" in c[1]]

    async def test_refresh_one_skips_cooling(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-cool")
        _set_cooling(acc)
        fresh_app.update_account(acc)

        res = await client.post(f"/admin/api/accounts/{acc.id}/refresh", headers=ADMIN_AUTH)
        assert res.status_code == 200
        body = res.json()
        assert body["ok"] is False
        assert "冷却" in body["message"]

    async def test_refresh_all_skips_invalid(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-invalid")
        acc.status = Status.INVALID
        acc.last_error = "鉴权失败 HTTP 401"
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await client.post("/admin/api/accounts/refresh",
                                json={"all": True}, headers=ADMIN_AUTH)
        assert res.status_code == 200
        body = res.json()
        assert body["count"] == 0
        assert body.get("skipped_invalid") == 1
        assert not [c for c in mock.state.calls[before:] if "/billing" in c[1]]

    async def test_claim_skips_cooling(self, gateway_client, fresh_app):
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-cool")
        _set_cooling(acc)
        fresh_app.update_account(acc)

        before = len(mock.state.calls)
        res = await client.post("/admin/api/claim", json={}, headers=ADMIN_AUTH)
        assert res.status_code == 200
        outcomes = res.json()["outcomes"]
        assert len(outcomes) == 1
        assert outcomes[0]["ok"] is False
        assert "冷却" in outcomes[0]["message"]
        # billing/claim 未被打到
        assert not [c for c in mock.state.calls[before:] if "/billing" in c[1]]

    async def test_refresh_still_works_for_active_accounts(self, gateway_client, fresh_app):
        """非冷却账号不受门控影响（防修过头）。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        seed_account(fresh_app, _GOOD_JWT, name="a-active")
        res = await client.post("/admin/api/accounts/refresh",
                                json={"all": True}, headers=ADMIN_AUTH)
        assert res.status_code == 200
        body = res.json()
        assert body["count"] == 1
        assert body["skipped_cooling"] == 0
        assert body["summary"]["ok"] == 1


def test_parse_retry_after():
    from app.routes.gateway import _parse_retry_after

    assert _parse_retry_after("30") == 30
    assert _parse_retry_after(" 45.0 ") == 45
    assert _parse_retry_after("0") is None       # 非正数不采信
    assert _parse_retry_after("-5") is None
    cap = settings.RETRY_429_WAIT_MAX
    assert _parse_retry_after("7200") == cap     # 长值封顶采信（防吊死客户端）
    assert _parse_retry_after("999999") == cap
    assert _parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT") is None  # HTTP-date 放弃
    assert _parse_retry_after(None) is None
    assert _parse_retry_after("") is None


@pytest.mark.integration
class TestAccountSuspended:
    async def test_suspended_3012_disables_immediately_with_upstream_reason(
        self, gateway_client, fresh_app
    ):
        """2026-11-28 生产实测：3012「account has been suspended」是账号停用结论。
        首次命中即禁用（不走 4 次退避），last_error 如实写停用，不换发设备指纹。"""
        client, mock = gateway_client
        from app.fingerprint import profile_for
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-susp")
        old_mid = profile_for(acc).device_mid
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["account_suspended_3012"]

        res = await client.post("/v1/messages", json=_MSG_BODY)
        assert res.status_code == 503
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.DISABLED
        assert after.cooling_until is None
        assert "上游已停用账号" in (after.last_error or "")
        assert "unusual activity" not in (after.last_error or "")
        assert profile_for(after).device_mid == old_mid

    async def test_unusual_activity_3012_still_backs_off(self, gateway_client, fresh_app):
        """对照组：unusual activity 仍按指数退避冷却，不被停用分支误吞。"""
        client, mock = gateway_client
        from tests.conftest import seed_account

        acc = seed_account(fresh_app, _RISK_JWT, name="a-ua")
        fresh_app.update_account(acc)
        mock.state.sequences[_RISK_JWT[:16]] = ["risk_control_3012"]

        await client.post("/v1/messages", json=_MSG_BODY)
        after = fresh_app.find("zai", acc.id)
        assert after.status == Status.COOLING
        assert "命中风控" in (after.last_error or "")

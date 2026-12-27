"""system 提示词真源新鲜度状态机（2026-10-31 文本校验波次防复发；
2026-11-09 v2.9.41 随上游 ebbc73e 将探测对象从旧 sidecar 切到
zcode_system.json 的 _meta，并新增 PROMPT_ALIGNED_VERSION 一致性）。

锁三件事：_meta 缺失/版本不齐/超龄任一命中即 stale；全对齐 + 未超龄 =
fresh；巡检结果落 meta 表供 admin API / healthcheck 读取。
"""

from __future__ import annotations

import json

import pytest

from app import constants, freshness
from app.store import store


@pytest.fixture(autouse=True)
def _isolated_sections(monkeypatch):
    """每个用例注入独立的 sidecar _meta，不污染真实模块状态。

    本机官方客户端版本同样必须钉住：部署机装了 ZCode 时读的是真实
    current.json，官方一自更新（2026-11-02 实测 3.17.1 → 3.17.2），「对齐」
    用例就会因宿主状态变红——那是部署机的漂移告警，不该是单测结论。
    漂移本身由 freshness 巡检落 meta 表供 healthcheck 读，路径不变。
    """
    holder: dict = {"meta": {}}

    # patch sections_meta（调用时求值）而非 _ZCODE_PROMPT（静态引用在 patch 时
    # 固化 holder["meta"] 的当时值，用例后续赋值会读不到——v2.9.41 教训）。
    monkeypatch.setattr(freshness, "sections_meta", lambda: holder["meta"])
    monkeypatch.setattr(freshness.hostinfo, "local_client_version",
                        lambda: constants.CLIENT_APP_VERSION)
    yield holder


def _meta(version=None, captured=None):
    # 默认跟随网关身份版本 + 当天日期：抬 PROMPT_ALIGNED_VERSION 时夹具自动同升，
    # 避免字面量版本或写死 captured_at 随日历过期（2026-12-27 抬 4.2.1 时踩过：
    # 写死 2026-11-20 超过 SECTIONS_STALE_DAYS=21 导致 4 个用例假红）。
    import datetime
    return {
        "client_version": version or constants.CLIENT_APP_VERSION,
        "captured_at": captured or datetime.date.today().isoformat(),
    }


def test_missing_meta_is_stale(_isolated_sections):
    st = freshness.status()
    assert st["stale"] and st["problems"]


def test_version_mismatch_with_gateway_is_stale(_isolated_sections):
    _isolated_sections["meta"] = _meta(version="3.16.3")
    st = freshness.status()
    assert st["stale"]
    assert any("≠ 网关身份版本" in p for p in st["problems"])


def test_local_client_older_than_sidecar_is_not_stale(_isolated_sections, monkeypatch):
    """网关跟预览新轨、本机官方运行时未更新 → 不是过时（2026-11-20 3.19.0 实例）。"""
    _isolated_sections["meta"] = _meta()
    monkeypatch.setattr(freshness.hostinfo, "local_client_version", lambda: "3.18.2")
    st = freshness.status()
    assert not st["stale"], st["problems"]
    assert st["local_client_version"] == "3.18.2"


def test_local_client_newer_than_sidecar_is_stale(_isolated_sections, monkeypatch):
    """本机官方运行时已升版而真源未跟：仍必须告警。"""
    _isolated_sections["meta"] = _meta(version="3.18.2", captured="2026-11-16")
    monkeypatch.setattr(freshness.hostinfo, "local_client_version", lambda: "3.19.0")
    st = freshness.status()
    assert st["stale"]
    assert any("新于真源" in p for p in st["problems"])


def test_prompt_aligned_mismatch_is_stale(_isolated_sections):
    """正文锁版本与 _meta 不同步（只抬 PROMPT_ALIGNED_VERSION 没移植文本）必须告警。"""
    _isolated_sections["meta"] = _meta()
    old = constants.PROMPT_ALIGNED_VERSION
    constants.PROMPT_ALIGNED_VERSION = "3.19.9"
    try:
        st = freshness.status()
        assert st["stale"]
        assert any("提示词正文版本" in p for p in st["problems"])
    finally:
        constants.PROMPT_ALIGNED_VERSION = old


def test_fresh_when_aligned_and_recent(_isolated_sections):
    import datetime
    today = datetime.date.today().isoformat()
    _isolated_sections["meta"] = _meta(captured=today)
    st = freshness.status()
    assert not st["stale"]
    assert st["age_days"] == 0


def test_overage_is_stale(_isolated_sections):
    import datetime
    old = (datetime.date.today() - datetime.timedelta(days=30)).isoformat()
    _isolated_sections["meta"] = _meta(captured=old)
    st = freshness.status()
    assert st["stale"]
    assert any("天未跟进" in p for p in st["problems"])


def test_check_and_record_persists_to_meta_table(_isolated_sections):
    _isolated_sections["meta"] = _meta()
    st = freshness.check_and_record()
    raw = store.get_setting("sections_freshness")
    assert raw and json.loads(raw)["sidecar_client_version"] == st["sidecar_client_version"]
    # stale_hint 读同一份缓存
    assert freshness.stale_hint() is None
    _isolated_sections["meta"] = _meta(version="3.16.3")
    freshness.check_and_record()
    hint = freshness.stale_hint()
    assert hint and "≠ 网关身份版本" in hint


def test_refresh_recomputes_and_writes_back(_isolated_sections):
    """refresh() 现算并回写 meta 表：读路径消官方升版后的巡检盲窗（2026-11-02
    实测：启动巡检 7 分钟后本机客户端自更新，控制台亮绿到下一跳）。"""
    _isolated_sections["meta"] = _meta()
    st = freshness.refresh()
    raw = store.get_setting("sections_freshness")
    assert raw and json.loads(raw)["sidecar_client_version"] == constants.CLIENT_APP_VERSION
    assert st["stale"] is False


def test_refresh_logs_only_on_transition(_isolated_sections, monkeypatch):
    """日志只在状态翻转/问题集变化时打——否则 30s 控制台轮询刷屏。"""
    calls: list[str] = []
    monkeypatch.setattr(freshness.logs, "info", lambda *a, **k: calls.append("info"))
    monkeypatch.setattr(freshness.logs, "warn", lambda *a, **k: calls.append("warn"))
    # 先钉住已知起点（store 跨用例共享，前序用例可能留下任意缓存状态）
    _isolated_sections["meta"] = _meta(version="3.16.3")
    freshness.refresh()
    calls.clear()
    _isolated_sections["meta"] = _meta()
    freshness.refresh()  # stale→fresh：info 一次
    freshness.refresh()  # 状态未变：不重复打
    assert calls == ["info"]
    _isolated_sections["meta"] = _meta(version="3.16.3")
    freshness.refresh()  # fresh→stale：warn 一次
    assert calls == ["info", "warn"]

"""采集完整率"停采不计"的口径（docs/requirements.md「采集完整率」「其他 · 停采时段」）。

纯 Python，不需要 Spark / Delta / PostgreSQL，CI 里直接跑。
区间取 Airflow 一次检查的 75 分钟（data_interval_start 往前 1 小时 → data_interval_end）。
"""

import importlib

import pytest
from completeness import completeness_stats, epoch_s

P = 10
START = epoch_s("2026-10-26 10:00:00")
END = epoch_s("2026-10-26 11:15:00")
FULL = list(range(START - 600, END + 600, P))          # 区间前后各多 10 分钟的快照


def stats(times, poll=P):
    return completeness_stats(times, START, END, poll)


def without(lo, hi, times=FULL):
    """去掉 [START+lo, START+hi) 秒之间的快照。"""
    return [t for t in times if not START + lo <= t < START + hi]


def test_normal_collection_is_complete():
    assert stats(FULL) == (450, 450, 0, 0.0)


def test_ten_minute_stop_is_not_counted():
    received, expected, stops, stopped = stats(without(1800, 2400))
    assert (received, expected, stops, stopped) == (390, 390, 1, 600.0)


def test_whole_window_stopped_is_not_applicable():
    received, expected, _, _ = stats(without(-600, 5100))
    assert (received, expected) == (0, 0)


def test_stop_across_window_start():
    received, expected, stops, _ = stats(without(-600, 300))      # 区间开始 5 分钟后才恢复
    assert stops == 1 and received == expected == 420


def test_stop_until_window_end():
    received, expected, stops, _ = stats([t for t in FULL if t < END - 900])
    assert stops == 1 and received == expected == 360


def test_snapshot_after_end_not_yet_in_lake_is_not_a_stop():
    received, expected, stops, _ = stats([t for t in FULL if t < END])   # 区间后的快照还没进湖
    assert (received, expected, stops) == (450, 450, 0)


@pytest.mark.parametrize("lost, ratio", [
    ([200], 449 / 450),              # 丢 1 轮
    ([200, 201], 448 / 450),         # 连续丢 2 轮：仍算丢轮
])
def test_one_or_two_missing_rounds_count_as_lost(lost, ratio):
    received, expected, stops, _ = stats([t for i, t in enumerate(FULL) if i - 60 not in lost])
    assert stops == 0 and received / expected == pytest.approx(ratio)


def test_three_missing_rounds_are_a_stop():
    received, expected, stops, stopped = stats([t for i, t in enumerate(FULL) if i - 60 not in (200, 201, 202)])
    assert (received, expected, stops, stopped) == (447, 447, 1, 30.0)


def test_frequent_loss_while_running_still_fails_strong_rule():
    received, expected, stops, _ = stats([t for i, t in enumerate(FULL) if i % 5])   # 每 5 轮丢 1 轮
    assert stops == 0 and received / expected == pytest.approx(0.8)


def test_duplicate_snapshot_counts_once():
    times = [t if i % 50 else t - P for i, t in enumerate(FULL)]   # 偶尔同一张快照拉了两次
    received, expected, stops, _ = stats(times)
    assert stops == 0 and expected == 450 and received == 441


def test_thirty_second_polling_uses_ninety_second_stop():
    full30 = list(range(START - 600, END + 600, 30))
    assert completeness_stats(full30, START, END, 30) == (150, 150, 0, 0.0)
    gap_60s = [t for t in full30 if t != START + 900]                # 60 秒没有快照：丢 1 轮
    assert completeness_stats(gap_60s, START, END, 30)[1:3] == (150, 0)
    stop = [t for t in full30 if not START + 1800 <= t < START + 2400]
    assert completeness_stats(stop, START, END, 30) == (130, 130, 1, 600.0)


def test_alert_engine_uses_three_poll_intervals(monkeypatch):
    pytest.importorskip("psycopg2")
    import alert_engine
    try:
        monkeypatch.setenv("DQ_POLL_INTERVAL", "30")
        assert importlib.reload(alert_engine).COLLECT_STALL_S == 90
        monkeypatch.setenv("DQ_POLL_INTERVAL", "10")
        assert importlib.reload(alert_engine).COLLECT_STALL_S == 30
    finally:
        monkeypatch.delenv("DQ_POLL_INTERVAL", raising=False)
        importlib.reload(alert_engine)

"""采集完整率的"停采不计"：停采判定和实收、应收轮次（docs/requirements.md「采集完整率」「其他 · 停采时段」）。

纯 Python，不依赖 Spark / Delta：dq_checks 用它算完整率，告警引擎用同一个停采轮数判 P1 采集中断，
单测在 CI 里直接跑。
"""

from __future__ import annotations

import calendar
from collections.abc import Iterable
from datetime import datetime
from itertools import pairwise

TS_FMT = "%Y-%m-%d %H:%M:%S"

# 相邻两张快照相隔超过这么多轮 = 停采（10 秒一轮即 30 秒）；P1 采集中断用同一个条件
COLLECT_STOP_ROUNDS = 3


def epoch_s(text: str) -> int:
    """'YYYY-MM-DD HH:MM:SS'（UTC）→ epoch 秒，不受进程时区影响。"""
    return calendar.timegm(datetime.strptime(text, TS_FMT).timetuple())


def completeness_stats(times: Iterable[int], start_s: int, end_s: int, poll_s: int,
                       stop_rounds: int = COLLECT_STOP_ROUNDS) -> tuple[int, int, int, float]:
    """数区间 [start_s, end_s) 的实收、应收轮次，停采时段不算应收。

    times：快照时间（epoch 秒），要带上区间前后各 stop_rounds 轮的快照，用来判断区间两头
    是不是停采；区间外的快照只用来判断，不算实收。
    停采时段：相邻两张快照相隔超过 stop_rounds × poll_s 秒，两张之间各让出半轮的那段时间。
    区间结束时最后一张快照离结束不到 stop_rounds 轮，下一张只是还没进湖，不算停采。
    返回 (实收, 应收, 停采段数, 停采秒数)；整段停采时应收为 0。
    """
    limit = stop_rounds * poll_s
    pts = sorted(set(times))
    inside = [t for t in pts if start_s <= t < end_s]
    before = [t for t in pts if start_s - limit <= t < start_s]
    after = [t for t in pts if end_s <= t <= end_s + limit]
    left = before[-1] if before else float("-inf")
    last = inside[-1] if inside else (before[-1] if before else None)
    if after:
        right = after[0]
    elif last is not None and end_s - last <= limit:
        right = end_s
    else:
        right = float("inf")

    stops, stopped = 0, 0.0
    for prev, nxt in pairwise([left, *inside, right]):
        if nxt - prev <= limit:
            continue
        # 两张快照之间各让出半轮：停采覆盖的是中间那段时间，不含前后各半轮的正常间隔
        lo, hi = max(prev + poll_s / 2, start_s), min(nxt - poll_s / 2, end_s)
        if hi > lo:
            stops += 1
            stopped += hi - lo

    expected = round((end_s - start_s - stopped) / poll_s)
    return len(inside), expected, stops, stopped

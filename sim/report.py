"""命令行报告：跑三种配置并对比每个请求的结局。"""
from __future__ import annotations

from .manager import Manager
from .models import Outcome, Request, RemovalPolicy
from .runner import run
from .workload import Workload, core_workload

OUTCOME_MARK = {
    Outcome.COMPLETED: "✓ 正常完成",
    Outcome.RETRY_COMPLETED: "✓ 重试后完成",
    Outcome.HANDOFF_COMPLETED: "✓ 交接后完成",
    Outcome.REJECTED_DRAINING: "✗ 失败：实例停接单",
    Outcome.DEAD_PEER: "✗ 失败：对端已退出",
    Outcome.DEADLINE_KILLED: "✗ 失败：超宽限期被杀",
    Outcome.NO_PEER: "✗ 失败：无可用端点",
}

ATTEMPT_MARK = {
    "OK": "成",
    "REJECTED_DRAINING": "拒",
    "DEAD_PEER": "死",
    "HANDOFF": "交接",
}


def attempt_path(req: Request) -> str:
    parts = []
    for a in req.attempts:
        parts.append(f"{a.instance}:{ATTEMPT_MARK.get(a.result, a.result)}")
    return " → ".join(parts) or "—"


def _requests(mgr: Manager):
    return sorted(mgr.requests.values(), key=lambda r: r.arrival)


def print_timeline(mgr: Manager, title: str) -> None:
    print(f"\n=== {title}：事件时间线（仅摘关键事件）===")
    keywords = ("摘除", "停止通知", "回执", "交接", "宽限", "空闲", "健康检查",
                "超宽限期", "DEADLINE", "无存活")
    for t, note in sorted(mgr.sim.event_log, key=lambda x: (x[0], x[1])):
        if any(k in note for k in keywords):
            print(f"  t={t:>5}  {note}")


def print_request_table(runs: list[tuple[str, Manager]]) -> None:
    print("\n=== 逐请求结局对比（括号内为尝试路径）===")
    base = runs[0][1]
    col_w = 34
    header = f"{'请求':<16}{'到达':>5}  {'种类':<10}" + "".join(
        f"{label:^{col_w}}" for label, _ in runs
    )
    print(header)
    print("-" * len(header))
    for req in _requests(base):
        row = f"{req.rid:<16}{req.arrival:>5}  {req.kind:<10}"
        for _, mgr in runs:
            r = mgr.requests[req.rid]
            mark = OUTCOME_MARK[r.outcome] if r.outcome else "— 未决"
            cell = f"{mark} [{attempt_path(r)}]"
            row += f"{cell:^{col_w}}"
        print(row)


def print_summary(mgr: Manager, title: str) -> None:
    print(f"\n--- 汇总：{title} ---")
    buckets: dict[Outcome, list[str]] = {}
    for req in _requests(mgr):
        assert req.outcome is not None, f"{req.rid} 没有结局"
        buckets.setdefault(req.outcome, []).append(req.rid)
    ok = sum(1 for r in _requests(mgr) if r.ok)
    print(f"  正常收尾 {ok} / 共 {len(mgr.requests)} 个请求")
    for outcome, rids in sorted(buckets.items(), key=lambda kv: kv[0].name):
        print(f"  {OUTCOME_MARK[outcome]:<22} {', '.join(rids)}")
    for name in ("A", "B"):
        inst = mgr.instances[name]
        print(f"  {name}：停止通知 {inst.stops_seen} 次（幂等后只生效 1 次），"
              f"退出 t={inst.exit_time}，端点摘除 t={mgr.registry.removal_time.get(name)}")
    print(f"  网关刷新间隔 {mgr.gateway.refresh_interval}ms，共刷新 "
          f"{mgr.gateway.refresh_count} 次")


def print_policy_verdict(results: dict[str, Manager]) -> None:
    print("\n=== 两种策略的关键差异 ===")
    early, ack = results["EARLY"], results["ACK_WAIT"]
    diffs = []
    for rid in sorted(early.requests, key=lambda x: early.requests[x].arrival):
        r1, r2 = early.requests[rid], ack.requests[rid]
        if r1.outcome is not r2.outcome or attempt_path(r1) != attempt_path(r2):
            diffs.append((rid, r1, r2))
    if not diffs:
        print("  两策略结局完全一致")
        return
    for rid, r1, r2 in diffs:
        print(f"  {rid}:")
        print(f"    EARLY    -> {OUTCOME_MARK[r1.outcome]} [{attempt_path(r1)}]")
        print(f"    ACK_WAIT -> {OUTCOME_MARK[r2.outcome]} [{attempt_path(r2)}]")


def main(workload: Workload | None = None, verbose: bool = True) -> dict[str, Manager]:
    wl = workload or core_workload()
    results = {
        "EARLY": run(wl.clone(), RemovalPolicy.EARLY),
        "ACK_WAIT": run(wl.clone(), RemovalPolicy.ACK_WAIT),
        "ACK_WAIT(回执丢失)": run(wl.clone(), RemovalPolicy.ACK_WAIT, ack_lost=True),
    }
    runs = list(results.items())
    if verbose:
        print_request_table(runs)
        for label, mgr in runs:
            print_summary(mgr, label)
        print_policy_verdict(results)
        print_timeline(results["EARLY"], "策略 EARLY")
        print_timeline(results["ACK_WAIT(回执丢失)"], "策略 ACK_WAIT 且回执丢失")
    return results


if __name__ == "__main__":
    main()

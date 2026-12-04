"""Human-readable text rendering and JSON serialization for reports."""
from __future__ import annotations

import dataclasses
import json
from typing import Any, Dict

from .models import MigrationReport


def report_to_dict(report: MigrationReport) -> Dict[str, Any]:
    data = dataclasses.asdict(report)
    for slc in data.get("slices", []):
        for blocked in slc.get("blocked", []):
            blocked["ref"] = "%s/%s" % (blocked.get("namespace", ""),
                                        blocked.get("name", ""))
        for route in slc.get("routes", []):
            route["ingress_ref"] = "%s/%s" % (route.get("namespace", ""),
                                              route.get("ingress", ""))
    return data


def report_to_json(report: MigrationReport, indent: int = 2) -> str:
    return json.dumps(report_to_dict(report), ensure_ascii=False,
                       indent=indent, default=str, sort_keys=False)


def _fmt_time(time: Any) -> str:
    if time is None:
        return "baseline"
    return str(time)


def render_text(report: MigrationReport) -> str:
    lines = []
    rule = "=" * 78
    thin = "-" * 78

    lines.append(rule)
    lines.append("IngressClass 迁移对账报告：%s" % report.name)
    lines.append("旧 IngressClass(source): %s | 新 IngressClass(target): %s"
                 % (report.source_class or "<未推断>",
                    report.target_class or "<未推断>"))
    lines.append("离线确定性分析：仅消费输入快照与事件，不连接 Kubernetes。")
    lines.append(rule)

    lines.append("")
    lines.append("[时间片总览]")
    lines.append("  %-4s %-10s %-16s %-14s %-8s %-10s %s" % (
        "slice", "time", "default_class", "serving_routes",
        "controllers", "conflicts", "blocked"))
    for slc in report.slices:
        serving = [r for r in slc.routes if r.serving]
        controllers = sorted({r.controller for r in serving if r.controller})
        blocking = sum(1 for b in slc.blocked if b.blocking)
        lines.append("  #%-3d %-10s %-16s %-14s %-8d %-10d %d" % (
            slc.index, _fmt_time(slc.time),
            slc.default_class or "<无>",
            "%d/%d" % (len(serving), len(slc.routes)),
            len(controllers), len(slc.conflicts), blocking))

    for slc in report.slices:
        lines.append("")
        lines.append(thin)
        lines.append("时间片 #%d（%s, time=%s）" % (
            slc.index, slc.label, _fmt_time(slc.time)))
        if slc.applied_event_types:
            lines.append("  应用事件: %s" % ", ".join(slc.applied_event_types))
        else:
            lines.append("  应用事件: 无（初始基线）")
        lines.append("  当前默认 IngressClass: %s"
                     % (slc.default_class or "<无>"))

        lines.append("  有效控制器与路由:")
        if not slc.controller_routes:
            lines.append("    （没有处于 serving 状态的控制器路由）")
        for controller in sorted(slc.controller_routes):
            route_ids = slc.controller_routes[controller]
            lines.append("    - controller=%s  routes=%d"
                         % (controller, len(route_ids)))
            for route_id in route_ids:
                lines.append("        %s" % route_id)

        lines.append("  冲突路由:")
        if not slc.conflicts:
            lines.append("    无")
        for conflict in slc.conflicts:
            lines.append("    [!] %s" % conflict.summary())
            for pc in conflict.path_conflicts:
                lines.append("          path=%s(%s) controllers=%s"
                             % (pc.path, pc.path_type,
                                " vs ".join(pc.controllers)))
                lines.append("            ingresses=%s"
                             % ", ".join(pc.ingress_refs))
                lines.append("            backends=%s"
                             % ", ".join(pc.backends or ["<none>"]))

        lines.append("  阻塞 Ingress:")
        if not slc.blocked:
            lines.append("    无")
        for blocked in slc.blocked:
            flag = "BLOCK" if blocked.blocking else "WARN "
            lines.append("    [%s] %s  phase=%s  class=%s  controller=%s"
                         % (flag, blocked.ref, blocked.phase,
                            blocked.effective_class or "<unresolved>",
                            blocked.controller or "<none>"))
            for reason in blocked.reasons:
                lines.append("          - (%s/%s) %s"
                             % (reason.severity, reason.code, reason.message))

    lines.append("")
    lines.append(rule)
    lines.append("[回滚顺序] 推荐计划（基于最终时间片 #%d, time=%s）"
                 % (report.rollback_plan.slice_index
                    if report.rollback_plan else -1,
                    _fmt_time(report.rollback_plan.time)
                    if report.rollback_plan else "-"))
    plan = report.rollback_plan
    if plan is not None and plan.steps:
        lines.append("  批次逆序回滚链: %s"
                     % (" -> ".join(plan.batch_sequence)
                        if plan.batch_sequence else "(独立 Ingress)"))
        for step in plan.steps:
            batch_desc = ("batch=%s#order=%s" % (step.batch_id,
                                                 step.batch_order)
                          if step.batch_id else "batch=<none>")
            lines.append("  %2d. [%s] %s | %s | %s -> %s"
                         % (step.sequence, step.priority.upper(),
                            step.ingress, batch_desc,
                            step.from_class or "<target>",
                            step.to_class or "<source? needs manual>"))
            lines.append("       依据: %s" % step.rationale)
            for reason in step.reasons:
                lines.append("       - %s" % reason)
    else:
        lines.append("  无需推荐回滚：最终时间片没有仍绑定目标类的 Ingress。")

    lines.append("")
    lines.append("[时间线中已发生的回滚事件（实际回滚顺序）]")
    if not report.rollback_events:
        lines.append("  无")
    for record in report.rollback_events:
        lines.append("  #%d (slice #%d, time=%s) scope=%s target=%s -> class=%s"
                     % (record.sequence, record.slice_index,
                        _fmt_time(record.time), record.scope, record.target,
                        record.to_class or "<none>"))
        lines.append("      涉及 Ingress: %s"
                     % ", ".join(record.ingresses))

    lines.append(rule)
    return "\n".join(lines)

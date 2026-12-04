"""Reconciler: turn each time slice into effective controllers and routes.

For every Ingress at a slice the reconciler resolves the effective
IngressClass (explicit ``ingressClassName`` or the current default), maps it
to its controller, evaluates TLS certificates, and then derives:

* ``routes``                - every host/path -> backend binding,
* ``conflicts``             - same domain/path served by >= 2 controllers,
* ``blocked``               - Ingresses that cannot be served safely,
* ``rollback_plan``         - reverse-batch rollback ordering.

All computation is deterministic and purely offline.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from .models import (
    BlockReason, BlockedIngress, Conflict, MigrationReport, PathConflict,
    RollbackPlan, RollbackStep, Route, Scenario, SliceReport,
    TLS_OK, TLS_SECRET_MISSING, TLS_CERT_INVALID, TLS_HOST_MISMATCH,
    TLS_EXPIRED, TLS_BAD_STATUSES,
    R_CLASS_NOT_FOUND, R_NO_DEFAULT_CLASS, R_CONTROLLER_NOT_FOUND,
    R_CONTROLLER_NOT_READY, R_CONTROLLER_INACTIVE,
    R_TLS_SECRET_MISSING, R_TLS_CERT_INVALID, R_TLS_HOST_MISMATCH,
    R_TLS_EXPIRED, R_ROUTE_CONFLICT,
    PHASE_EXTERNAL,
    parse_time, cert_covers_host, host_matches_pattern,
)
from .state_machine import (
    TimelineSlice, build_timeline, resolve_effective_class,
    infer_source_class, infer_target_class,
)


TLS_BLOCKER_CODES = {
    TLS_SECRET_MISSING: R_TLS_SECRET_MISSING,
    TLS_CERT_INVALID: R_TLS_CERT_INVALID,
    TLS_HOST_MISMATCH: R_TLS_HOST_MISMATCH,
    TLS_EXPIRED: R_TLS_EXPIRED,
}

PRIORITY_RANK = {"critical": 0, "high": 1, "normal": 2}


def _slice_datetime(time: Any):
    if time is None:
        return None
    kind, normalized = parse_time(time)
    return normalized if kind == "dt" else None


def evaluate_tls(host: str, ingress, snapshot) -> tuple:
    """Evaluate the TLS certificate covering ``host``.

    Returns ``(status, secret_ref_or_name, message)``.  A host without a TLS
    block is ``TLS_OK`` (plain HTTP).
    """
    block = None
    for candidate in ingress.tls:
        if any(host_matches_pattern(host, pattern) for pattern in candidate.hosts):
            block = candidate
            break
    if block is None:
        return TLS_OK, None, ""

    secret_name = block.secret_name
    secret = snapshot.secrets.get("%s/%s" % (ingress.namespace, secret_name))
    if secret is None:
        return (TLS_SECRET_MISSING, secret_name,
                "Ingress %s 主机 %s 引用的 TLS Secret %s/%s 不存在（新控制器缺证书）"
                % (ingress.ref, host, ingress.namespace, secret_name))
    if not secret.valid:
        return (TLS_CERT_INVALID, secret.ref,
                "TLS Secret %s 缺少有效的 tls.crt/tls.key 或证书不可解析"
                % secret.ref)
    if not cert_covers_host(host, secret.domains):
        return (TLS_HOST_MISMATCH, secret.ref,
                "TLS Secret %s 证书 SAN %s 不覆盖主机 %s（证书域名错误）"
                % (secret.ref, secret.domains or "[]", host))
    slice_dt = _slice_datetime(snapshot.time)
    if secret.not_after and slice_dt is not None:
        try:
            _, expiry = parse_time(secret.not_after)
            if expiry < slice_dt:
                return (TLS_EXPIRED, secret.ref,
                        "TLS Secret %s 证书已于 %s 过期（时间片 %s）"
                        % (secret.ref, secret.not_after, snapshot.time))
        except Exception:
            pass
    return TLS_OK, secret.ref, ""


def build_routes(timeline_slice: TimelineSlice) -> List[Route]:
    snapshot = timeline_slice.snapshot
    routes: List[Route] = []
    for ingress in sorted(snapshot.ingresses.values(), key=lambda i: i.ref):
        requested, effective = resolve_effective_class(
            ingress, snapshot.default_class)
        cls = snapshot.classes.get(effective) if effective else None
        controller_name: Optional[str] = None
        controller = None
        if cls is not None:
            controller_name = cls.controller or None
            if controller_name:
                controller = snapshot.controllers.get(controller_name)
            if controller is None:
                watched = [c for c in snapshot.controllers.values()
                           if c.ingress_class == cls.name]
                if watched:
                    controller = watched[0]
                    controller_name = controller.name
        serving = bool(controller is not None and controller.ready
                        and controller.active)

        for rule in sorted(ingress.rules, key=lambda r: r.host):
            paths = rule.paths or []
            if not paths:
                paths = [_default_path()]
            for path_rule in sorted(paths, key=lambda p: (p.path, p.path_type)):
                tls_status, tls_secret, _msg = evaluate_tls(
                    rule.host, ingress, snapshot)
                routes.append(Route(
                    slice_index=timeline_slice.index,
                    time=timeline_slice.time,
                    namespace=ingress.namespace,
                    ingress=ingress.name,
                    host=rule.host,
                    path=path_rule.path or "/",
                    path_type=path_rule.path_type or "Prefix",
                    backend=(path_rule.backend.ref
                             if path_rule.backend is not None else None),
                    requested_class=requested,
                    effective_class=effective,
                    controller=controller_name,
                    serving=serving,
                    tls_terminated=any(
                        any(host_matches_pattern(rule.host, p)
                            for p in block.hosts)
                        for block in ingress.tls),
                    tls_secret=tls_secret,
                    tls_status=tls_status,
                ))
    routes.sort(key=lambda r: (r.host, r.path, r.ingress_ref))
    return routes


def _default_path():
    from .models import PathRule
    return PathRule(path="/", path_type="ImplementationSpecific", backend=None)


def detect_conflicts(routes: List[Route], slice_index: int,
                    time: Any) -> List[Conflict]:
    by_host: Dict[str, List[Route]] = {}
    for route in routes:
        if route.serving and route.controller:
            by_host.setdefault(route.host, []).append(route)

    conflicts: List[Conflict] = []
    for host in sorted(by_host):
        host_routes = by_host[host]
        controllers = sorted({r.controller for r in host_routes})
        if len(controllers) < 2:
            continue

        path_groups: Dict[tuple, List[Route]] = {}
        for route in host_routes:
            path_groups.setdefault((route.path, route.path_type), []).append(route)

        path_conflicts: List[PathConflict] = []
        for (path, path_type), group in sorted(path_groups.items()):
            group_controllers = sorted({r.controller for r in group})
            if len(group_controllers) < 2:
                continue
            path_conflicts.append(PathConflict(
                path=path,
                path_type=path_type,
                controllers=group_controllers,
                ingress_refs=sorted({r.ingress_ref for r in group}),
                backends=sorted({r.backend for r in group if r.backend}),
            ))

        tls_statuses = [r.tls_status for r in host_routes
                        if r.tls_terminated]
        tls_divergence = (TLS_OK in tls_statuses
                          and any(s in TLS_BAD_STATUSES for s in tls_statuses))
        backends = {r.backend for r in host_routes if r.backend}
        backend_divergence = len(backends) > 1

        if tls_divergence or backend_divergence:
            severity = "critical"
        else:
            severity = "high"

        conflicts.append(Conflict(
            slice_index=slice_index, time=time, host=host,
            kind="cross_controller", severity=severity,
            controllers=controllers,
            ingresses=sorted({r.ingress_ref for r in host_routes}),
            path_conflicts=path_conflicts,
            tls_divergence=tls_divergence,
            backend_divergence=backend_divergence,
        ))
    return conflicts


def build_blocked(ingress, routes: List[Route],
                  conflicts: List[Conflict], snapshot,
                  slice_index: int, time: Any, phase: str) -> BlockedIngress:
    reasons: List[BlockReason] = []
    requested, effective = resolve_effective_class(
        ingress, snapshot.default_class)
    controller_name: Optional[str] = None

    if not effective:
        reasons.append(BlockReason(
            R_NO_DEFAULT_CLASS,
            "Ingress %s 未显式指定 ingressClassName，且当前没有默认 "
            "IngressClass" % ingress.ref))
    else:
        cls = snapshot.classes.get(effective)
        if cls is None:
            reasons.append(BlockReason(
                R_CLASS_NOT_FOUND,
                "Ingress %s 解析到的 IngressClass %r 不存在"
                % (ingress.ref, effective)))
        else:
            controller = None
            if cls.controller:
                controller_name = cls.controller
                controller = snapshot.controllers.get(cls.controller)
            if controller is None:
                watched = [c for c in snapshot.controllers.values()
                           if c.ingress_class == cls.name]
                if watched:
                    controller = watched[0]
                    controller_name = controller.name
            if controller is None:
                reasons.append(BlockReason(
                    R_CONTROLLER_NOT_FOUND,
                    "IngressClass %s 的 controller %r 未在 controller 清单中"
                    "注册" % (effective, cls.controller or "<empty>")))
            else:
                if not controller.active:
                    reasons.append(BlockReason(
                        R_CONTROLLER_INACTIVE,
                        "控制器 %s 处于 inactive（未部署/不接流量）"
                        % controller.name))
                elif not controller.ready:
                    reasons.append(BlockReason(
                        R_CONTROLLER_NOT_READY,
                        "控制器 %s 尚未 Ready（replicas=%d）"
                        % (controller.name, controller.replicas)))

    for rule in ingress.rules:
        status, _secret, message = evaluate_tls(rule.host, ingress, snapshot)
        if status in TLS_BLOCKER_CODES:
            reasons.append(BlockReason(
                TLS_BLOCKER_CODES[status], message))

    for conflict in conflicts:
        if ingress.ref in conflict.ingresses:
            other = [c for c in conflict.controllers]
            reasons.append(BlockReason(
                R_ROUTE_CONFLICT,
                "域名 %s 同时被控制器 [%s] 承载，路由归属不一致"
                % (conflict.host, ", ".join(other))))

    return BlockedIngress(
        slice_index=slice_index, time=time,
        namespace=ingress.namespace, name=ingress.name, phase=phase,
        requested_class=requested, effective_class=effective,
        controller=controller_name, reasons=reasons)


def reconcile_slice(timeline_slice: TimelineSlice,
                    scenario: Scenario) -> SliceReport:
    snapshot = timeline_slice.snapshot
    routes = build_routes(timeline_slice)
    conflicts = detect_conflicts(routes, timeline_slice.index,
                                 timeline_slice.time)

    blocked: List[BlockedIngress] = []
    for ingress in sorted(snapshot.ingresses.values(), key=lambda i: i.ref):
        phase = snapshot.phases.get(ingress.ref, PHASE_EXTERNAL)
        item = build_blocked(
            ingress, routes, conflicts, snapshot,
            timeline_slice.index, timeline_slice.time, phase)
        if item.reasons:
            blocked.append(item)

    controller_routes: Dict[str, List[str]] = {}
    for route in routes:
        if route.serving and route.controller:
            controller_routes.setdefault(route.controller, []).append(
                route.route_id)
    for controller in controller_routes:
        controller_routes[controller].sort()

    return SliceReport(
        index=timeline_slice.index,
        time=timeline_slice.time,
        label=timeline_slice.label,
        applied_event_types=[event.type for event in timeline_slice.events],
        default_class=snapshot.default_class,
        routes=routes,
        controller_routes=controller_routes,
        conflicts=conflicts,
        blocked=blocked,
        phases=dict(snapshot.phases),
    )


def plan_rollback(snapshot, slice_report: SliceReport,
                  scenario: Scenario) -> RollbackPlan:
    target = scenario.target_class or infer_target_class(scenario)
    source = infer_source_class(scenario, snapshot, target)

    blocked_by_ref: Dict[str, BlockedIngress] = {
        item.ref: item for item in slice_report.blocked}

    batch_of: Dict[str, str] = {}
    for batch in snapshot.batches.values():
        for ref in batch.ingresses:
            batch_of[ref] = batch.id

    candidates: List[str] = []
    for ref, ingress in snapshot.ingresses.items():
        _, effective = resolve_effective_class(ingress,
                                               snapshot.default_class)
        if target is not None and effective == target:
            candidates.append(ref)
    candidates.sort()

    def priority_for(ref: str) -> str:
        blocked = blocked_by_ref.get(ref)
        codes = {reason.code for reason in blocked.reasons} if blocked else set()
        if codes & {R_TLS_SECRET_MISSING, R_TLS_CERT_INVALID,
                    R_TLS_HOST_MISMATCH, R_TLS_EXPIRED, R_ROUTE_CONFLICT}:
            return "critical"
        if codes & {R_CLASS_NOT_FOUND, R_NO_DEFAULT_CLASS,
                    R_CONTROLLER_NOT_FOUND, R_CONTROLLER_NOT_READY,
                    R_CONTROLLER_INACTIVE}:
            return "high"
        return "normal"

    def sort_key(ref: str):
        batch_id = batch_of.get(ref)
        batch = snapshot.batches.get(batch_id) if batch_id else None
        if batch is not None:
            # Newest batch (largest order) first: reverse migration order.
            return (0, -batch.order, PRIORITY_RANK[priority_for(ref)], ref)
        # Ingresses not tracked by a batch are planned after batch rollbacks.
        return (1, 0, PRIORITY_RANK[priority_for(ref)], ref)

    ordered = sorted(candidates, key=sort_key)

    steps: List[RollbackStep] = []
    batch_sequence: List[str] = []
    for sequence, ref in enumerate(ordered, start=1):
        batch_id = batch_of.get(ref)
        batch = snapshot.batches.get(batch_id) if batch_id else None
        restore = ((batch.source_class
                    if batch is not None and batch.source_class
                    else None) or source or "")
        priority = priority_for(ref)
        blocked = blocked_by_ref.get(ref)
        reasons: List[str] = []
        if blocked is not None:
            reasons = ["[%s] %s" % (r.code, r.message)
                       for r in blocked.reasons]
        if not reasons:
            reasons.append("路由健康但属于已迁移批次，按逆序回滚以收敛状态")

        if batch is not None:
            group_desc = "批次 %s(order=%d)" % (batch.id, batch.order)
            if batch_id not in batch_sequence:
                batch_sequence.append(batch_id)
        else:
            group_desc = "未纳入发布批次的独立 Ingress"

        if priority == "critical":
            rationale = "%s 存在证书/冲突类严重问题，优先回滚以恢复一致路由" % ref
        elif priority == "high":
            rationale = "%s 存在控制器/类解析阻塞，需要优先回滚" % ref
        else:
            rationale = "%s 健康，按批次逆序回滚" % ref

        steps.append(RollbackStep(
            sequence=sequence,
            batch_id=batch_id,
            batch_order=batch.order if batch is not None else None,
            ingress=ref,
            from_class=target or "",
            to_class=restore,
            priority=priority,
            reasons=reasons,
            rationale=rationale,
        ))

    return RollbackPlan(
        slice_index=slice_report.index,
        time=slice_report.time,
        source_class=source,
        target_class=target,
        batch_sequence=batch_sequence,
        steps=steps,
    )


def analyze(scenario: Scenario) -> MigrationReport:
    """Run the full state machine + reconciler over all time slices."""
    return Reconciler(scenario).reconcile()


class Reconciler:
    """Stateful facade over the event state machine and slice reconciliation.

    Usage::

        reconciler = Reconciler(scenario)
        report = reconciler.reconcile()
        slice_report = reconciler.slice_at(4)
        plan = reconciler.rollback_plan(index=7)
    """

    def __init__(self, scenario: Scenario):
        self.scenario = scenario
        self.timeline, self.state_machine = build_timeline(scenario)
        self.slice_reports: List[SliceReport] = [
            reconcile_slice(slice, scenario) for slice in self.timeline]
        self.report = self._assemble_report()

    def _assemble_report(self) -> MigrationReport:
        final_timeline = self.timeline[-1]
        final_report = self.slice_reports[-1]
        plan = plan_rollback(final_timeline.snapshot, final_report,
                             self.scenario)
        return MigrationReport(
            name=self.scenario.name,
            source_class=(self.state_machine.source_class
                          or self.scenario.source_class),
            target_class=(self.state_machine.target_class
                          or self.scenario.target_class),
            slices=self.slice_reports,
            rollback_plan=plan,
            rollback_events=list(final_timeline.snapshot.rollback_events),
        )

    def reconcile(self) -> MigrationReport:
        """Return the full :class:`MigrationReport`."""
        return self.report

    def slice_at(self, index: int) -> SliceReport:
        """Return the reconciliation result for one time-slice index."""
        return self.slice_reports[index]

    def rollback_plan(self, index: Optional[int] = None) -> RollbackPlan:
        """Rollback plan for the final slice (default) or a given slice."""
        if index is None:
            return self.report.rollback_plan
        timeline_slice = self.timeline[index]
        return plan_rollback(timeline_slice.snapshot,
                             self.slice_reports[index], self.scenario)


def analyze_dict(data: Dict[str, Any]) -> MigrationReport:
    from .models import scenario_from_dict
    return analyze(scenario_from_dict(data))

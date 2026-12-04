"""Event-sourced migration state machine.

The machine replays the declarative event stream on top of the initial
objects and produces one immutable-ish :class:`WorldSnapshot` per time slice.

Per Ingress the lifecycle is::

    on_old -> batch_pending -> batch_running -> migrated
                                  |             |
                                  +--> rollback -> rolled_back

A rollback event mutates the Ingress back to the source class (the
``old object rollback`` case) and is recorded in occurrence order.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .models import (
    Batch, Controller, Event, Ingress, IngressClass, Scenario, ScenarioError,
    TLSSecret, RollbackEventRecord, Transition,
    EV_CLASS_ADDED, EV_CLASS_UPDATED, EV_CLASS_DELETED,
    EV_DEFAULT_CLASS_CHANGED,
    EV_CONTROLLER_ADDED, EV_CONTROLLER_UPDATED, EV_CONTROLLER_REMOVED,
    EV_CONTROLLER_STATUS,
    EV_SECRET_ADDED, EV_SECRET_UPDATED, EV_SECRET_DELETED,
    EV_BATCH_STARTED, EV_BATCH_COMPLETED, EV_BATCH_FAILED, EV_BATCH_PAUSED,
    EV_INGRESS_UPDATED, EV_ROLLBACK,
    PHASE_ON_OLD, PHASE_BATCH_PENDING, PHASE_BATCH_RUNNING, PHASE_MIGRATED,
    PHASE_ROLLING_BACK, PHASE_ROLLED_BACK, PHASE_EXTERNAL,
    parse_class, parse_controller, parse_secret, parse_batch,
    parse_host_rule, parse_tls_block, parse_ref,
    time_sort_key, time_group_key,
)


@dataclass
class WorldSnapshot:
    index: int
    time: Any
    classes: Dict[str, IngressClass]
    controllers: Dict[str, Controller]
    ingresses: Dict[str, Ingress]
    secrets: Dict[str, TLSSecret]
    batches: Dict[str, Batch]
    default_class: Optional[str]
    phases: Dict[str, str]
    transitions: List[Transition]
    rollback_events: List[RollbackEventRecord]
    applied_events: List[Event]


@dataclass
class TimelineSlice:
    index: int
    time: Any
    label: str
    events: List[Event]
    snapshot: WorldSnapshot


def resolve_effective_class(ingress: Ingress,
                             default_class: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Return ``(requested_class, effective_class)``.

    An explicit ``spec.ingressClassName`` always wins; otherwise the current
    cluster default IngressClass is used.  ``effective_class`` is ``None``
    when no class can be resolved.
    """
    if ingress.ingress_class:
        return ingress.ingress_class, ingress.ingress_class
    if default_class:
        return None, default_class
    return None, None


def infer_target_class(scenario: Scenario) -> Optional[str]:
    if scenario.target_class:
        return scenario.target_class
    counts: Dict[str, int] = {}
    for batch in scenario.batches:
        if batch.target_class:
            counts[batch.target_class] = counts.get(batch.target_class, 0) + 1
    if not counts:
        return None
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def infer_source_class(scenario: Scenario,
                       snapshot: Optional[WorldSnapshot] = None,
                       target: Optional[str] = None) -> Optional[str]:
    if scenario.source_class:
        return scenario.source_class
    for batch in scenario.batches:
        if batch.source_class:
            return batch.source_class
    if snapshot is not None:
        default = snapshot.default_class
        if default and default != target:
            return default
        names = sorted(snapshot.classes.keys())
        others = [n for n in names if n != target]
        if others:
            return others[0]
    return None


class MigrationStateMachine:
    """Applies events to a mutable world and records phase transitions."""

    def __init__(self, scenario: Scenario):
        self.scenario = scenario
        self.source_class = scenario.source_class
        self.target_class = infer_target_class(scenario)

        self.classes: Dict[str, IngressClass] = {
            c.name: copy.deepcopy(c) for c in scenario.classes}
        self.controllers: Dict[str, Controller] = {
            c.name: copy.deepcopy(c) for c in scenario.controllers}
        self.ingresses: Dict[str, Ingress] = {
            i.ref: copy.deepcopy(i) for i in scenario.ingresses}
        self.secrets: Dict[str, TLSSecret] = {
            s.ref: copy.deepcopy(s) for s in scenario.secrets}
        self.batches: Dict[str, Batch] = {
            b.id: copy.deepcopy(b) for b in scenario.batches}

        defaults = [c.name for c in self.classes.values() if c.is_default]
        self.default_class: Optional[str] = defaults[0] if defaults else None
        if self.default_class is not None:
            for cls in self.classes.values():
                cls.is_default = cls.name == self.default_class

        if not self.source_class:
            self.source_class = infer_source_class(scenario, None,
                                                    self.target_class)

        self.phases: Dict[str, str] = {}
        self.transitions: List[Transition] = []
        self.rollback_records: List[RollbackEventRecord] = []
        self._init_phases()

    # -- phase helpers -----------------------------------------------------
    def _phase_for_class(self, ingress: Ingress) -> str:
        _, effective = resolve_effective_class(ingress, self.default_class)
        if self.target_class and effective == self.target_class:
            return PHASE_MIGRATED
        if self.source_class and effective == self.source_class:
            return PHASE_ON_OLD
        return PHASE_EXTERNAL

    def _init_phases(self) -> None:
        batch_members = self._batch_membership()
        for ref, ingress in self.ingresses.items():
            phase = self._phase_for_class(ingress)
            if ref in batch_members and phase == PHASE_ON_OLD:
                phase = PHASE_BATCH_PENDING
            self.phases[ref] = phase

    def _batch_membership(self) -> Dict[str, str]:
        membership: Dict[str, str] = {}
        for batch in sorted(self.batches.values(), key=lambda b: (b.order, b.id)):
            for ref in batch.ingresses:
                membership[ref] = batch.id
        return membership

    def _transition(self, ref: str, event: Event, to_phase: str,
                    reason: str) -> None:
        from_phase = self.phases.get(ref, PHASE_EXTERNAL)
        if from_phase == to_phase:
            return
        self.phases[ref] = to_phase
        self.transitions.append(Transition(
            slice_index=getattr(self, "_current_slice", 0),
            time=event.time, ingress=ref, event_type=event.type,
            from_phase=from_phase, to_phase=to_phase, reason=reason))

    # -- snapshot -----------------------------------------------------------
    def snapshot(self, index: int, time: Any,
                 applied_events: List[Event]) -> WorldSnapshot:
        return WorldSnapshot(
            index=index, time=time,
            classes=copy.deepcopy(self.classes),
            controllers=copy.deepcopy(self.controllers),
            ingresses=copy.deepcopy(self.ingresses),
            secrets=copy.deepcopy(self.secrets),
            batches=copy.deepcopy(self.batches),
            default_class=self.default_class,
            phases=dict(self.phases),
            transitions=list(self.transitions),
            rollback_events=list(self.rollback_records),
            applied_events=list(applied_events),
        )

    # -- event dispatch -----------------------------------------------------
    def apply(self, event: Event, slice_index: int) -> None:
        self._current_slice = slice_index
        handler = {
            EV_CLASS_ADDED: self._apply_class_added,
            EV_CLASS_UPDATED: self._apply_class_updated,
            EV_CLASS_DELETED: self._apply_class_deleted,
            EV_DEFAULT_CLASS_CHANGED: self._apply_default_changed,
            EV_CONTROLLER_ADDED: self._apply_controller_upsert,
            EV_CONTROLLER_UPDATED: self._apply_controller_upsert,
            EV_CONTROLLER_REMOVED: self._apply_controller_removed,
            EV_CONTROLLER_STATUS: self._apply_controller_status,
            EV_SECRET_ADDED: self._apply_secret_upsert,
            EV_SECRET_UPDATED: self._apply_secret_upsert,
            EV_SECRET_DELETED: self._apply_secret_deleted,
            EV_BATCH_STARTED: self._apply_batch_started,
            EV_BATCH_COMPLETED: self._apply_batch_completed,
            EV_BATCH_FAILED: self._apply_batch_failed,
            EV_BATCH_PAUSED: self._apply_batch_paused,
            EV_INGRESS_UPDATED: self._apply_ingress_updated,
            EV_ROLLBACK: self._apply_rollback,
        }.get(event.type)
        if handler is None:  # pragma: no cover - guarded by parser
            raise ScenarioError("no handler for event %s" % event.type)
        handler(event)

    @staticmethod
    def _nested_or_flat(payload: Dict[str, Any], key: str) -> Dict[str, Any]:
        nested = payload.get(key)
        if isinstance(nested, dict):
            return nested
        return payload

    def _set_default(self, name: str) -> None:
        if name not in self.classes:
            raise ScenarioError(
                "default_class_changed references unknown IngressClass %r"
                % name)
        self.default_class = name
        for cls in self.classes.values():
            cls.is_default = cls.name == name

    def _recompute_implicit_phases(self, event: Event, reason: str) -> None:
        """Class-less Ingresses follow the default class; refresh phases."""
        for ref, ingress in self.ingresses.items():
            if ingress.ingress_class is None:
                self._transition(ref, event, self._phase_for_class(ingress),
                                reason)

    def _apply_class_added(self, event: Event) -> None:
        data = self._nested_or_flat(event.payload, "class")
        cls = parse_class(data)
        self.classes[cls.name] = cls
        if cls.is_default:
            self._set_default(cls.name)
            self._recompute_implicit_phases(
                event, "new default IngressClass %s" % cls.name)

    def _apply_class_updated(self, event: Event) -> None:
        data = self._nested_or_flat(event.payload, "class")
        name = str(data.get("name") or event.payload.get("name") or "")
        if not name:
            raise ScenarioError("class_updated requires 'name'")
        existing = self.classes.get(name)
        if existing is None:
            cls = parse_class(data)
            self.classes[cls.name] = cls
        else:
            if "controller" in data:
                existing.controller = str(data["controller"] or "")
            if "is_default" in data or "default" in data:
                flag = bool(data.get("is_default", data.get("default")))
                if flag:
                    self._set_default(name)
                    self._recompute_implicit_phases(
                        event, "default IngressClass changed to %s" % name)
                else:
                    existing.is_default = False
                    if self.default_class == name:
                        self.default_class = None
            if "name" in data and str(data["name"]) != name:
                new_name = str(data["name"])
                self.classes.pop(name)
                existing.name = new_name
                self.classes[new_name] = existing
                if self.default_class == name:
                    self.default_class = new_name

    def _apply_class_deleted(self, event: Event) -> None:
        name = str(event.payload.get("name")
                   or event.payload.get("class") or "")
        self.classes.pop(name, None)
        if self.default_class == name:
            self.default_class = None

    def _apply_default_changed(self, event: Event) -> None:
        name = str(event.payload.get("class")
                   or event.payload.get("name") or "")
        if not name:
            raise ScenarioError("default_class_changed requires 'class'")
        self._set_default(name)
        self._recompute_implicit_phases(
            event, "default IngressClass changed to %s" % name)

    def _apply_controller_upsert(self, event: Event) -> None:
        data = self._nested_or_flat(event.payload, "controller")
        ctrl = parse_controller(data)
        self.controllers[ctrl.name] = ctrl

    def _apply_controller_removed(self, event: Event) -> None:
        name = str(event.payload.get("name") or "")
        self.controllers.pop(name, None)

    def _apply_controller_status(self, event: Event) -> None:
        name = str(event.payload.get("name") or "")
        ctrl = self.controllers.get(name)
        if ctrl is None:
            raise ScenarioError("controller_status references unknown "
                                "controller %r" % name)
        if "ready" in event.payload:
            ctrl.ready = bool(event.payload["ready"])
        if "active" in event.payload:
            ctrl.active = bool(event.payload["active"])
        if "replicas" in event.payload:
            ctrl.replicas = int(event.payload["replicas"] or 0)

    def _apply_secret_upsert(self, event: Event) -> None:
        data = self._nested_or_flat(event.payload, "secret")
        secret = parse_secret(data)
        self.secrets[secret.ref] = secret

    def _apply_secret_deleted(self, event: Event) -> None:
        namespace = str(event.payload.get("namespace", "default"))
        name = str(event.payload.get("name") or "")
        self.secrets.pop("%s/%s" % (namespace, name), None)

    def _apply_batch_started(self, event: Event) -> None:
        data = event.payload.get("batch")
        if isinstance(data, dict):
            batch = parse_batch(data)
            self.batches[batch.id] = batch
        batch_id = str(event.payload.get("batch")
                        if isinstance(event.payload.get("batch"), str)
                        else event.payload.get("id", ""))
        if not batch_id and isinstance(data, dict):
            batch_id = str(data.get("id") or data.get("name") or "")
        batch = self.batches.get(batch_id)
        if batch is None:
            raise ScenarioError("batch_started references unknown batch %r"
                                % batch_id)
        batch.status = "running"
        for ref in batch.ingresses:
            if ref in self.ingresses:
                self._transition(ref, event, PHASE_BATCH_RUNNING,
                                "batch %s started" % batch.id)

    def _apply_batch_completed(self, event: Event) -> None:
        batch_id = str(event.payload.get("batch")
                        if isinstance(event.payload.get("batch"), str)
                        else event.payload.get("id", ""))
        batch = self.batches.get(batch_id)
        if batch is None:
            raise ScenarioError("batch_completed references unknown batch %r"
                                % batch_id)
        batch.status = "completed"
        target = batch.target_class or self.target_class
        for ref in batch.ingresses:
            ingress = self.ingresses.get(ref)
            if ingress is None:
                continue
            _, effective = resolve_effective_class(ingress,
                                                   self.default_class)
            if target and effective == target:
                self._transition(ref, event, PHASE_MIGRATED,
                                 "batch %s completed" % batch.id)
            else:
                self._transition(ref, event, PHASE_BATCH_RUNNING,
                                 "batch %s completed but Ingress not yet "
                                 "on target class" % batch.id)

    def _apply_batch_failed(self, event: Event) -> None:
        batch_id = str(event.payload.get("batch")
                        if isinstance(event.payload.get("batch"), str)
                        else event.payload.get("id", ""))
        batch = self.batches.get(batch_id)
        if batch is None:
            raise ScenarioError("batch_failed references unknown batch %r"
                                % batch_id)
        batch.status = "failed"

    def _apply_batch_paused(self, event: Event) -> None:
        batch_id = str(event.payload.get("batch")
                        if isinstance(event.payload.get("batch"), str)
                        else event.payload.get("id", ""))
        batch = self.batches.get(batch_id)
        if batch is None:
            raise ScenarioError("batch_paused references unknown batch %r"
                                % batch_id)
        batch.status = "paused"

    def _find_ingress(self, payload: Dict[str, Any]) -> Optional[Ingress]:
        target = payload.get("ingress")
        if isinstance(target, str):
            ns, name = parse_ref(target)
            return self.ingresses.get("%s/%s" % (ns, name))
        if isinstance(target, dict):
            ns = target.get("namespace", "default")
            name = target.get("name")
            if name:
                return self.ingresses.get("%s/%s" % (ns, name))
        namespace = payload.get("namespace") or "default"
        name = payload.get("name")
        if name:
            return self.ingresses.get("%s/%s" % (namespace, name))
        return None

    def _apply_ingress_updated(self, event: Event) -> None:
        ingress = self._find_ingress(event.payload)
        if ingress is None:
            raise ScenarioError("ingress_updated references unknown Ingress")
        payload = event.payload
        new_class = payload.get("ingress_class",
                                 payload.get("ingressClassName",
                                             payload.get("class")))
        class_changed = new_class is not None
        old_phase = self.phases.get(ingress.ref, PHASE_EXTERNAL)
        if class_changed:
            ingress.ingress_class = str(new_class) if new_class else None
        if isinstance(payload.get("rules"), list):
            ingress.rules = [parse_host_rule(r) for r in payload["rules"]]
        if isinstance(payload.get("tls"), list):
            ingress.tls = [parse_tls_block(t) for t in payload["tls"]]

        if not class_changed:
            # Spec-only update (e.g. certificate reference fix) does not move
            # the migration lifecycle phase.
            return

        to_phase = self._phase_for_class(ingress)
        reason = "ingress object updated"
        if to_phase == PHASE_MIGRATED:
            reason = "Ingress now bound to target class %s" % (
                self.target_class or ingress.ingress_class)
        elif to_phase == PHASE_ON_OLD:
            if old_phase in (PHASE_MIGRATED, PHASE_BATCH_RUNNING,
                             PHASE_BATCH_PENDING, PHASE_ROLLING_BACK):
                # The Ingress object itself was reverted to the old class:
                # treat this as an old-object rollback even without a dedicated
                # rollback event.
                to_phase = PHASE_ROLLED_BACK
                reason = ("Ingress object reverted to source class %s"
                          % (self.source_class or ingress.ingress_class))
            else:
                reason = "Ingress bound to source class %s" % (
                    self.source_class or ingress.ingress_class)
        self._transition(ingress.ref, event, to_phase, reason)

    def _apply_rollback(self, event: Event) -> None:
        payload = event.payload
        scope = str(payload.get("scope", "ingress"))
        restore = payload.get("to_class") or payload.get("target_class")
        restore = str(restore) if restore else self.source_class

        refs: List[str] = []
        target_label = ""
        batch_id: Optional[str] = None

        if scope == "batch":
            batch_ref = payload.get("batch")
            batch_id = str(batch_ref if isinstance(batch_ref, str)
                           else payload.get("id", ""))
            batch = self.batches.get(batch_id)
            if batch is None:
                raise ScenarioError("rollback references unknown batch %r"
                                    % batch_id)
            refs = list(batch.ingresses)
            target_label = "batch:%s" % batch.id
            if not restore:
                restore = batch.source_class
            batch.status = "rolled_back"
        elif scope == "all":
            target = self.target_class
            for ref, ingress in self.ingresses.items():
                _, effective = resolve_effective_class(ingress,
                                                       self.default_class)
                if target and effective == target:
                    refs.append(ref)
            target_label = "all-on-%s" % (target or "target")
        else:
            target = payload.get("ingress") or payload.get("target")
            if isinstance(target, dict):
                target = "%s/%s" % (target.get("namespace", "default"),
                                     target.get("name"))
            if not isinstance(target, str):
                raise ScenarioError("rollback(ingress) requires 'ingress'")
            parse_ref(target)
            refs = [target]
            target_label = "ingress:%s" % target

        rolled: List[str] = []
        for ref in refs:
            ingress = self.ingresses.get(ref)
            if ingress is None:
                raise ScenarioError("rollback references unknown Ingress %r"
                                    % ref)
            if restore:
                ingress.ingress_class = restore
            self._transition(ref, event, PHASE_ROLLED_BACK,
                             "rollback to %s" % (restore or "previous class"))
            rolled.append(ref)

        record = RollbackEventRecord(
            sequence=len(self.rollback_records) + 1,
            slice_index=getattr(self, "_current_slice", 0),
            time=event.time, scope=scope, target=target_label,
            to_class=restore, ingresses=rolled)
        self.rollback_records.append(record)


def build_timeline(scenario: Scenario) -> Tuple[List[TimelineSlice],
                                                MigrationStateMachine]:
    """Replay all events and return the ordered time slices + machine."""
    machine = MigrationStateMachine(scenario)
    slices: List[TimelineSlice] = [
        TimelineSlice(index=0, time=None, label="baseline", events=[],
                      snapshot=machine.snapshot(0, None, [])),
    ]

    ordered = sorted(scenario.events,
                     key=lambda e: (time_sort_key(e.time), e.index))
    groups: List[Tuple[Any, List[Event]]] = []
    for event in ordered:
        key = time_group_key(event.time)
        if not groups or groups[-1][0] != key:
            groups.append((key, [event]))
        else:
            groups[-1][1].append(event)

    for slice_index, (_, events) in enumerate(groups, start=1):
        for event in events:
            machine.apply(event, slice_index)
        representative = events[0].time
        slices.append(TimelineSlice(
            index=slice_index, time=representative,
            label="slice-%d" % slice_index, events=events,
            snapshot=machine.snapshot(slice_index, representative, events)))

    return slices, machine

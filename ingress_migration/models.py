"""Domain model and JSON (de)serialization for the migration validator.

The package is an *offline* analyzer: every object is supplied as a plain
declarative input (dict/JSON).  It never connects to a Kubernetes API server.

Compatibility: Python 3.8.2+ (no 3.9+ syntax or stdlib features).
"""
from __future__ import annotations

import datetime as _dt
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


class ScenarioError(ValueError):
    """Raised when the declarative scenario input is invalid."""


# ---------------------------------------------------------------------------
# Event types (the event stream is the source of truth for the timeline)
# ---------------------------------------------------------------------------
EV_CLASS_ADDED = "class_added"
EV_CLASS_UPDATED = "class_updated"
EV_CLASS_DELETED = "class_deleted"
EV_DEFAULT_CLASS_CHANGED = "default_class_changed"
EV_CONTROLLER_ADDED = "controller_added"
EV_CONTROLLER_UPDATED = "controller_updated"
EV_CONTROLLER_REMOVED = "controller_removed"
EV_CONTROLLER_STATUS = "controller_status"
EV_SECRET_ADDED = "secret_added"
EV_SECRET_UPDATED = "secret_updated"
EV_SECRET_DELETED = "secret_deleted"
EV_BATCH_STARTED = "batch_started"
EV_BATCH_COMPLETED = "batch_completed"
EV_BATCH_FAILED = "batch_failed"
EV_BATCH_PAUSED = "batch_paused"
EV_INGRESS_UPDATED = "ingress_updated"
EV_ROLLBACK = "rollback"

ALL_EVENT_TYPES = {
    EV_CLASS_ADDED, EV_CLASS_UPDATED, EV_CLASS_DELETED,
    EV_DEFAULT_CLASS_CHANGED,
    EV_CONTROLLER_ADDED, EV_CONTROLLER_UPDATED, EV_CONTROLLER_REMOVED,
    EV_CONTROLLER_STATUS,
    EV_SECRET_ADDED, EV_SECRET_UPDATED, EV_SECRET_DELETED,
    EV_BATCH_STARTED, EV_BATCH_COMPLETED, EV_BATCH_FAILED, EV_BATCH_PAUSED,
    EV_INGRESS_UPDATED, EV_ROLLBACK,
}


# ---------------------------------------------------------------------------
# Migration lifecycle phases for a single Ingress object
# ---------------------------------------------------------------------------
PHASE_ON_OLD = "on_old"                # bound to the source (old) class
PHASE_BATCH_PENDING = "batch_pending"  # scheduled in a batch, not started
PHASE_BATCH_RUNNING = "batch_running"  # its batch has started
PHASE_MIGRATED = "migrated"            # bound to the target (new) class
PHASE_ROLLING_BACK = "rolling_back"
PHASE_ROLLED_BACK = "rolled_back"      # reverted to the source class
PHASE_EXTERNAL = "external_class"      # bound to some other class


# ---------------------------------------------------------------------------
# TLS evaluation statuses and blocker reason codes
# ---------------------------------------------------------------------------
TLS_OK = "ok"
TLS_SECRET_MISSING = "secret_missing"
TLS_CERT_INVALID = "cert_invalid"
TLS_HOST_MISMATCH = "host_mismatch"
TLS_EXPIRED = "expired"

TLS_BAD_STATUSES = {TLS_SECRET_MISSING, TLS_CERT_INVALID,
                    TLS_HOST_MISMATCH, TLS_EXPIRED}

R_CLASS_NOT_FOUND = "ingress_class_not_found"
R_NO_DEFAULT_CLASS = "no_default_class"
R_CONTROLLER_NOT_FOUND = "controller_not_found"
R_CONTROLLER_NOT_READY = "controller_not_ready"
R_CONTROLLER_INACTIVE = "controller_inactive"
R_TLS_SECRET_MISSING = "tls_secret_missing"
R_TLS_CERT_INVALID = "tls_cert_invalid"
R_TLS_HOST_MISMATCH = "tls_host_mismatch"
R_TLS_EXPIRED = "tls_expired"
R_ROUTE_CONFLICT = "route_conflict"

CRITICAL_REASONS = {
    R_CLASS_NOT_FOUND, R_NO_DEFAULT_CLASS, R_CONTROLLER_NOT_FOUND,
    R_CONTROLLER_NOT_READY, R_CONTROLLER_INACTIVE,
    R_TLS_SECRET_MISSING, R_TLS_CERT_INVALID, R_TLS_HOST_MISMATCH,
    R_TLS_EXPIRED, R_ROUTE_CONFLICT,
}


# ---------------------------------------------------------------------------
# Time helpers
# ---------------------------------------------------------------------------
_TICK_RE = re.compile(r"^[tT]?(\d+)$")


def parse_time(value: Any):
    """Normalize an event time.

    Accepts:
      * int / float logical ticks (``0``, ``1``, ...)
      * strings like ``"t3"`` / ``"3"`` (logical ticks)
      * ISO-8601 strings (trailing ``Z`` is accepted on Python 3.8)

    Returns a ``(kind, normalized)`` tuple where kind is ``"tick"`` or
    ``"dt"``.
    """
    if isinstance(value, bool):
        raise ScenarioError("event time must be an int or ISO-8601 string")
    if isinstance(value, int):
        return "tick", value
    if isinstance(value, float):
        return "tick", int(value)
    if isinstance(value, _dt.datetime):
        dt = value if value.tzinfo is not None else value.replace(
            tzinfo=_dt.timezone.utc)
        return "dt", dt
    if isinstance(value, str):
        text = value.strip()
        match = _TICK_RE.match(text)
        if match:
            return "tick", int(match.group(1))
        iso = text
        if iso.endswith("Z") or iso.endswith("z"):
            iso = iso[:-1] + "+00:00"
        try:
            parsed = _dt.datetime.fromisoformat(iso)
        except ValueError as exc:
            raise ScenarioError(
                "unparseable event time %r: %s" % (value, exc))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=_dt.timezone.utc)
        return "dt", parsed
    raise ScenarioError("unsupported event time type: %r" % type(value))


def time_sort_key(value: Any) -> float:
    """Ordering key: logical ticks first, then absolute timestamps."""
    kind, normalized = parse_time(value)
    if kind == "tick":
        return float(normalized)
    return normalized.timestamp()


def time_group_key(value: Any):
    """Hashable key used to group events that happen in one time slice."""
    kind, normalized = parse_time(value)
    if kind == "tick":
        return ("tick", normalized)
    return ("dt", normalized.isoformat())


def host_matches_pattern(host: str, pattern: str) -> bool:
    """Exact match or one-label wildcard match (``*.example.com``)."""
    host = (host or "").lower().rstrip(".")
    pattern = (pattern or "").lower().rstrip(".")
    if not pattern:
        return False
    if pattern.startswith("*."):
        suffix = pattern[1:]  # ".example.com"
        return host.endswith(suffix) and host.count(".") == suffix.count(".")
    return host == pattern


def cert_covers_host(host: str, domains: List[str]) -> bool:
    if not domains:
        # No SAN information supplied: do not flag coverage.
        return True
    return any(host_matches_pattern(host, domain) for domain in domains)


def parse_ref(ref: str) -> tuple:
    """Parse ``namespace/name`` references."""
    if not isinstance(ref, str) or "/" not in ref:
        raise ScenarioError("expected 'namespace/name' reference, got %r" % ref)
    namespace, name = ref.split("/", 1)
    if not namespace or not name:
        raise ScenarioError("invalid 'namespace/name' reference: %r" % ref)
    return namespace, name


# ---------------------------------------------------------------------------
# Input objects
# ---------------------------------------------------------------------------
@dataclass
class IngressClass:
    name: str
    controller: str = ""        # spec.controller, e.g. "k8s.io/ingress-nginx"
    is_default: bool = False    # is-default-class annotation


@dataclass
class Controller:
    name: str                   # matches IngressClass.controller
    ingress_class: str = ""     # IngressClass name watched by this controller
    ready: bool = True
    active: bool = True         # deployed and receiving traffic
    replicas: int = 0
    tls_enabled: bool = True


@dataclass
class Backend:
    service: str
    port: int = 80

    @property
    def ref(self) -> str:
        return "%s:%s" % (self.service, self.port)


@dataclass
class PathRule:
    path: str = "/"
    path_type: str = "Prefix"
    backend: Optional[Backend] = None


@dataclass
class HostRule:
    host: str
    paths: List[PathRule] = field(default_factory=list)


@dataclass
class TLSBlock:
    hosts: List[str] = field(default_factory=list)
    secret_name: str = ""


@dataclass
class Ingress:
    namespace: str
    name: str
    ingress_class: Optional[str] = None  # spec.ingressClassName; None -> default
    rules: List[HostRule] = field(default_factory=list)
    tls: List[TLSBlock] = field(default_factory=list)
    labels: Dict[str, str] = field(default_factory=dict)

    @property
    def ref(self) -> str:
        return "%s/%s" % (self.namespace, self.name)


@dataclass
class TLSSecret:
    namespace: str
    name: str
    domains: List[str] = field(default_factory=list)  # certificate SANs
    valid: bool = True        # tls.crt/tls.key present and parseable
    not_after: Optional[str] = None  # ISO-8601 expiry

    @property
    def ref(self) -> str:
        return "%s/%s" % (self.namespace, self.name)


@dataclass
class Batch:
    id: str
    order: int
    ingresses: List[str] = field(default_factory=list)
    target_class: str = ""
    source_class: Optional[str] = None
    status: str = "planned"  # planned/running/completed/failed/paused/rolled_back


@dataclass
class Event:
    time: Any
    type: str
    payload: Dict[str, Any] = field(default_factory=dict)
    index: int = 0


@dataclass
class Scenario:
    name: str = "ingress-migration"
    description: str = ""
    source_class: Optional[str] = None
    target_class: Optional[str] = None
    classes: List[IngressClass] = field(default_factory=list)
    controllers: List[Controller] = field(default_factory=list)
    ingresses: List[Ingress] = field(default_factory=list)
    secrets: List[TLSSecret] = field(default_factory=list)
    batches: List[Batch] = field(default_factory=list)
    events: List[Event] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Result objects
# ---------------------------------------------------------------------------
@dataclass
class Route:
    slice_index: int
    time: Any
    namespace: str
    ingress: str
    host: str
    path: str
    path_type: str
    backend: Optional[str]
    requested_class: Optional[str]
    effective_class: Optional[str]
    controller: Optional[str]
    serving: bool
    tls_terminated: bool
    tls_secret: Optional[str]
    tls_status: str = TLS_OK

    @property
    def ingress_ref(self) -> str:
        return "%s/%s" % (self.namespace, self.ingress)

    @property
    def route_id(self) -> str:
        return "%s|%s|%s" % (self.ingress_ref, self.host, self.path)


@dataclass
class PathConflict:
    path: str
    path_type: str
    controllers: List[str]
    ingress_refs: List[str]
    backends: List[str]


@dataclass
class Conflict:
    slice_index: int
    time: Any
    host: str
    kind: str
    severity: str
    controllers: List[str]
    ingresses: List[str]
    path_conflicts: List[PathConflict]
    tls_divergence: bool
    backend_divergence: bool

    def summary(self) -> str:
        controllers = " vs ".join(self.controllers)
        bits = ["主机 %s 同时由控制器 %s 承载" % (self.host, controllers)]
        if self.backend_divergence:
            bits.append("后端不一致")
        if self.tls_divergence:
            bits.append("TLS 证书状态不一致")
        path_desc = ", ".join(
            "%s[%s]" % (pc.path, "/".join(pc.controllers))
            for pc in self.path_conflicts)
        return "%s；冲突路径: %s；严重度=%s" % (
            "，".join(bits), path_desc, self.severity)


@dataclass
class BlockReason:
    code: str
    message: str
    severity: str = "blocker"  # blocker | warning


@dataclass
class BlockedIngress:
    slice_index: int
    time: Any
    namespace: str
    name: str
    phase: str
    requested_class: Optional[str]
    effective_class: Optional[str]
    controller: Optional[str]
    reasons: List[BlockReason] = field(default_factory=list)

    @property
    def ref(self) -> str:
        return "%s/%s" % (self.namespace, self.name)

    @property
    def blocking(self) -> bool:
        return any(r.severity == "blocker" for r in self.reasons)


@dataclass
class RollbackStep:
    sequence: int
    batch_id: Optional[str]
    batch_order: Optional[int]
    ingress: str
    from_class: str
    to_class: str
    priority: str  # critical | high | normal
    reasons: List[str]
    rationale: str


@dataclass
class RollbackPlan:
    slice_index: int
    time: Any
    source_class: Optional[str]
    target_class: Optional[str]
    batch_sequence: List[str] = field(default_factory=list)
    steps: List[RollbackStep] = field(default_factory=list)


@dataclass
class RollbackEventRecord:
    sequence: int
    slice_index: int
    time: Any
    scope: str
    target: str
    to_class: Optional[str]
    ingresses: List[str]


@dataclass
class Transition:
    slice_index: int
    time: Any
    ingress: str
    event_type: str
    from_phase: str
    to_phase: str
    reason: str


@dataclass
class SliceReport:
    index: int
    time: Any
    label: str
    applied_event_types: List[str]
    default_class: Optional[str]
    routes: List[Route] = field(default_factory=list)
    controller_routes: Dict[str, List[str]] = field(default_factory=dict)
    conflicts: List[Conflict] = field(default_factory=list)
    blocked: List[BlockedIngress] = field(default_factory=list)
    phases: Dict[str, str] = field(default_factory=dict)


@dataclass
class MigrationReport:
    name: str
    source_class: Optional[str]
    target_class: Optional[str]
    slices: List[SliceReport] = field(default_factory=list)
    rollback_plan: Optional[RollbackPlan] = None
    rollback_events: List[RollbackEventRecord] = field(default_factory=list)
    engine: str = "ingress_migration"

    def final_slice(self) -> SliceReport:
        return self.slices[-1]


# ---------------------------------------------------------------------------
# Dict parsing
# ---------------------------------------------------------------------------
def _as_dict(value: Any, what: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise ScenarioError("%s must be an object" % what)
    return value


def _as_list(value: Any, what: str) -> list:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ScenarioError("%s must be a list" % what)
    return value


def parse_class(data: Dict[str, Any]) -> IngressClass:
    name = data.get("name") or data.get("metadata", {}).get("name")
    if not name:
        raise ScenarioError("IngressClass missing 'name'")
    return IngressClass(
        name=str(name),
        controller=str(data.get("controller", "") or ""),
        is_default=bool(data.get("is_default", data.get("default", False))),
    )


def parse_controller(data: Dict[str, Any]) -> Controller:
    name = data.get("name")
    if not name:
        raise ScenarioError("controller missing 'name'")
    return Controller(
        name=str(name),
        ingress_class=str(data.get("ingress_class", data.get("class", "")) or ""),
        ready=bool(data.get("ready", True)),
        active=bool(data.get("active", True)),
        replicas=int(data.get("replicas", 0) or 0),
        tls_enabled=bool(data.get("tls_enabled", True)),
    )


def parse_backend(data: Any) -> Optional[Backend]:
    if data is None:
        return None
    if isinstance(data, str):
        if ":" in data:
            service, port = data.rsplit(":", 1)
            try:
                return Backend(service=service, port=int(port))
            except ValueError:
                return Backend(service=data, port=80)
        return Backend(service=data, port=80)
    data = _as_dict(data, "backend")
    service = data.get("service") or data.get("name")
    if not service:
        return None
    port = data.get("port", 80)
    if isinstance(port, dict):  # Kubernetes ServicePort name form
        port = port.get("number", 80)
    return Backend(service=str(service), port=int(port))


def parse_path_rule(data: Dict[str, Any]) -> PathRule:
    return PathRule(
        path=str(data.get("path", "/") or "/"),
        path_type=str(data.get("path_type", data.get("pathType", "Prefix"))
                      or "Prefix"),
        backend=parse_backend(data.get("backend")),
    )


def parse_host_rule(data: Dict[str, Any]) -> HostRule:
    host = data.get("host") or data.get("hostname")
    if not host:
        raise ScenarioError("Ingress rule missing 'host'")
    paths = [parse_path_rule(p) for p in _as_list(data.get("paths"), "paths")]
    if not paths:
        paths = [PathRule(path="/", path_type="ImplementationSpecific",
                          backend=None)]
    return HostRule(host=str(host), paths=paths)


def parse_tls_block(data: Dict[str, Any]) -> TLSBlock:
    hosts = data.get("hosts", [])
    if isinstance(hosts, str):
        hosts = [hosts]
    secret = data.get("secret_name") or data.get("secretName") or ""
    return TLSBlock(hosts=[str(h) for h in hosts], secret_name=str(secret))


def parse_ingress(data: Dict[str, Any]) -> Ingress:
    namespace = data.get("namespace") or data.get("metadata", {}).get(
        "namespace", "default")
    name = data.get("name") or data.get("metadata", {}).get("name")
    if not name:
        raise ScenarioError("Ingress missing 'name'")
    class_name = data.get("ingress_class", data.get("ingressClassName"))
    rules_raw = _as_list(data.get("rules"), "rules")
    rules = [parse_host_rule(r) for r in rules_raw]
    tls_raw = _as_list(data.get("tls"), "tls")
    tls = [parse_tls_block(t) for t in tls_raw]
    labels = data.get("labels") or data.get("metadata", {}).get("labels") or {}
    if not isinstance(labels, dict):
        labels = {}
    return Ingress(
        namespace=str(namespace), name=str(name),
        ingress_class=(str(class_name) if class_name else None),
        rules=rules, tls=tls, labels={str(k): str(v) for k, v in labels.items()},
    )


def parse_secret(data: Dict[str, Any]) -> TLSSecret:
    namespace = data.get("namespace") or data.get("metadata", {}).get(
        "namespace", "default")
    name = data.get("name") or data.get("metadata", {}).get("name")
    if not name:
        raise ScenarioError("TLS secret missing 'name'")
    domains = data.get("domains", data.get("cert_domains", []))
    if isinstance(domains, str):
        domains = [domains]
    return TLSSecret(
        namespace=str(namespace), name=str(name),
        domains=[str(d) for d in domains],
        valid=bool(data.get("valid", data.get("cert_valid", True))),
        not_after=data.get("not_after", data.get("notAfter")),
    )


def parse_batch(data: Dict[str, Any]) -> Batch:
    batch_id = data.get("id") or data.get("name")
    if not batch_id:
        raise ScenarioError("batch missing 'id'")
    ingresses = data.get("ingresses", [])
    if isinstance(ingresses, str):
        ingresses = [ingresses]
    return Batch(
        id=str(batch_id),
        order=int(data.get("order", 0) or 0),
        ingresses=[str(i) for i in ingresses],
        target_class=str(data.get("target_class", data.get("targetClass", ""))
                         or ""),
        source_class=(str(data["source_class"])
                      if data.get("source_class") else None),
        status=str(data.get("status", "planned") or "planned"),
    )


def parse_event(data: Dict[str, Any], index: int = 0) -> Event:
    if "type" not in data:
        raise ScenarioError("event missing 'type'")
    event_type = str(data["type"])
    if event_type not in ALL_EVENT_TYPES:
        raise ScenarioError("unknown event type %r" % event_type)
    if "time" not in data:
        raise ScenarioError("event %s missing 'time'" % event_type)
    payload = data.get("payload")
    if payload is None:
        payload = {k: v for k, v in data.items()
                   if k not in ("time", "type")}
    if not isinstance(payload, dict):
        raise ScenarioError("event payload must be an object")
    return Event(time=data["time"], type=event_type, payload=dict(payload),
                 index=index)


def scenario_from_dict(data: Dict[str, Any]) -> Scenario:
    data = _as_dict(data, "scenario")
    scenario = Scenario(
        name=str(data.get("name", "ingress-migration")),
        description=str(data.get("description", "")),
        source_class=(str(data["source_class"])
                       if data.get("source_class") else None),
        target_class=(str(data["target_class"])
                       if data.get("target_class") else None),
        classes=[parse_class(c) for c in _as_list(data.get("classes"), "classes")],
        controllers=[parse_controller(c)
                     for c in _as_list(data.get("controllers"), "controllers")],
        ingresses=[parse_ingress(i)
                   for i in _as_list(data.get("ingresses"), "ingresses")],
        secrets=[parse_secret(s)
                 for s in _as_list(data.get("secrets"), "secrets")],
        batches=[parse_batch(b) for b in _as_list(data.get("batches"), "batches")],
        events=[parse_event(e, idx)
                for idx, e in enumerate(_as_list(data.get("events"), "events"))],
    )
    validate_scenario(scenario)
    return scenario


def validate_scenario(scenario: Scenario) -> None:
    """Cross-object sanity checks; raises ScenarioError on hard mistakes."""
    class_names = {c.name for c in scenario.classes}
    controller_names = {c.name for c in scenario.controllers}
    ingress_refs = {i.ref for i in scenario.ingresses}

    defaults = [c.name for c in scenario.classes if c.is_default]
    if len(defaults) > 1:
        raise ScenarioError(
            "multiple default IngressClasses at baseline: %s" % defaults)

    for cls in scenario.classes:
        if cls.controller and cls.controller not in controller_names:
            raise ScenarioError(
                "IngressClass %r references unknown controller %r"
                % (cls.name, cls.controller))

    for ctrl in scenario.controllers:
        if ctrl.ingress_class and ctrl.ingress_class not in class_names:
            raise ScenarioError(
                "controller %r references unknown IngressClass %r"
                % (ctrl.name, ctrl.ingress_class))

    for ingress in scenario.ingresses:
        if ingress.ingress_class and ingress.ingress_class not in class_names:
            raise ScenarioError(
                "Ingress %s references unknown IngressClass %r"
                % (ingress.ref, ingress.ingress_class))
    for batch in scenario.batches:
        if batch.target_class and batch.target_class not in class_names:
            raise ScenarioError(
                "batch %s targets unknown IngressClass %r"
                % (batch.id, batch.target_class))
        for ref in batch.ingresses:
            ns, name = parse_ref(ref)
            if "%s/%s" % (ns, name) not in ingress_refs:
                raise ScenarioError(
                    "batch %s references unknown Ingress %r"
                    % (batch.id, ref))

    if scenario.target_class and scenario.target_class not in class_names:
        raise ScenarioError("migration target_class %r not in classes"
                            % scenario.target_class)
    if scenario.source_class and scenario.source_class not in class_names:
        raise ScenarioError("migration source_class %r not in classes"
                            % scenario.source_class)

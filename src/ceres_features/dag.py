"""Static deterministic DAG with pure derived nodes and caller-folded roots.

Roots receive complete immutable fold results from admitted stream logs. Derived
nodes depend only on the supplied outputs; time-sensitive nodes must depend on
an explicit clock root. Telemetry is separate from every node's canonical bytes.
"""

from __future__ import annotations

import hashlib
import heapq
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from ceres_contracts.contracts import CeresBaseModel
from ceres_features.models import FeatureIntegrityError, StabilizationReport
from ceres_replay.models import canonical_payload_bytes


class FeatureGraphCycleError(FeatureIntegrityError):
    """The static graph contains unresolved cyclic dependencies."""

    def __init__(self, residual_nodes: tuple[str, ...]) -> None:
        self.residual_nodes = residual_nodes
        super().__init__(f"cycle leaves residual nodes: {', '.join(residual_nodes)}")


class FeatureNode(Protocol):
    """Pure derived function; no accumulation or implicit time dependency."""

    @property
    def node_id(self) -> str: ...

    @property
    def dependencies(self) -> tuple[str, ...]: ...

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> CeresBaseModel: ...


@dataclass(frozen=True)
class RootNode:
    """Identity for a stateful root whose complete fold is supplied by the caller."""

    node_id: str


@dataclass(frozen=True)
class StabilizationResult:
    """Detached outputs, canonical bytes, and unhashed execution telemetry."""

    outputs: Mapping[str, CeresBaseModel]
    canonical_bytes: Mapping[str, bytes]
    report: StabilizationReport

    def sha256(self, node_id: str) -> str:
        return hashlib.sha256(self.canonical_bytes[node_id]).hexdigest()


@dataclass(frozen=True)
class _Definition:
    dependencies: tuple[str, ...]
    evaluate: Callable[[Mapping[str, CeresBaseModel]], CeresBaseModel] | None


def _canonical_bytes(value: CeresBaseModel) -> bytes:
    if not isinstance(value, CeresBaseModel):
        raise FeatureIntegrityError("node output must be a CERES model")
    try:
        return canonical_payload_bytes(value.model_dump(mode="json"))
    except ValueError as exc:  # e.g. NaN/Infinity are not canonical JSON
        raise FeatureIntegrityError(
            f"node output is not canonical JSON: {exc}"
        ) from exc


def _copy_value(value: CeresBaseModel) -> CeresBaseModel:
    # JSON roundtrip also supports the immutable mapping fields in admission.
    payload = _canonical_bytes(value)
    copied = type(value).model_validate_json(payload)
    if _canonical_bytes(copied) != payload:
        raise FeatureIntegrityError("node model roundtrip changed canonical bytes")
    return copied


class FeatureDAG:
    """Compile once with Kahn, then stabilize using exact byte equality.

    The first call supplies every root; later calls may supply a subset. An empty
    update reuses the last outputs. With cutoff disabled every node is evaluated.
    Each identity keeps one output model class so byte equality is sufficient.
    A failed evaluation leaves the last successful cache and clock intact.
    Instances are single-caller objects; callbacks must not reenter this object.
    """

    def __init__(self, nodes: Sequence[RootNode | FeatureNode]) -> None:
        definitions: dict[str, _Definition] = {}
        for node in nodes:
            node_id = node.node_id
            if not isinstance(node_id, str) or not node_id.strip():
                raise FeatureIntegrityError("node_id must be nonempty text")
            if node_id in definitions:
                raise FeatureIntegrityError(f"duplicate node_id: {node_id}")
            if isinstance(node, RootNode):
                definitions[node_id] = _Definition((), None)
                continue
            if isinstance(node.dependencies, (str, bytes)):
                raise FeatureIntegrityError(
                    f"dependencies must be a sequence: {node_id}"
                )
            dependencies = tuple(node.dependencies)
            if not dependencies:
                raise FeatureIntegrityError(
                    f"derived node needs dependencies: {node_id}"
                )
            if any(not isinstance(dep, str) or not dep.strip() for dep in dependencies):
                raise FeatureIntegrityError(f"invalid dependencies: {node_id}")
            if len(set(dependencies)) != len(dependencies):
                raise FeatureIntegrityError(f"duplicate dependencies: {node_id}")
            if not callable(node.evaluate):
                raise FeatureIntegrityError(f"missing evaluator: {node_id}")
            definitions[node_id] = _Definition(
                tuple(sorted(dependencies)), node.evaluate
            )
        if not definitions:
            raise FeatureIntegrityError("graph must contain a root")

        dependents: dict[str, list[str]] = {key: [] for key in sorted(definitions)}
        for node_id in sorted(definitions):
            for dependency in definitions[node_id].dependencies:
                if dependency not in definitions:
                    raise FeatureIntegrityError(f"unknown dependency: {dependency}")
                dependents[dependency].append(node_id)
        degree = {
            key: len(definitions[key].dependencies) for key in sorted(definitions)
        }
        ready = [key for key in sorted(degree) if degree[key] == 0]
        heapq.heapify(ready)
        heights: dict[str, int] = {}
        compiled: list[str] = []
        while ready:
            node_id = heapq.heappop(ready)
            dependencies = definitions[node_id].dependencies
            height = (
                1 + max(heights[dep] for dep in dependencies) if dependencies else 0
            )
            if height > 128:
                raise FeatureIntegrityError(f"node height exceeds 128: {node_id}")
            heights[node_id] = height
            compiled.append(node_id)
            for dependent in dependents[node_id]:
                degree[dependent] -= 1
                if degree[dependent] == 0:
                    heapq.heappush(ready, dependent)
        if len(compiled) != len(definitions):
            raise FeatureGraphCycleError(
                tuple(key for key in sorted(degree) if degree[key])
            )

        self._definitions = MappingProxyType(definitions)
        self._dependents = MappingProxyType(
            {key: tuple(dependents[key]) for key in sorted(dependents)}
        )
        self._heights = MappingProxyType(heights)
        self._compiled = tuple(compiled)
        self._roots = tuple(
            key for key in sorted(definitions) if not definitions[key].dependencies
        )
        self._values: dict[str, CeresBaseModel] = {}
        self._bytes: dict[str, bytes] = {}
        self._as_of_utc: int | None = None
        self._stabilizing = False

    @property
    def heights(self) -> Mapping[str, int]:
        return self._heights

    @property
    def compiled_nodes(self) -> tuple[str, ...]:
        return self._compiled

    @property
    def root_ids(self) -> tuple[str, ...]:
        return self._roots

    def stabilize(
        self,
        roots: Mapping[str, CeresBaseModel],
        *,
        as_of_utc: int,
        cutoff: bool = True,
    ) -> StabilizationResult:
        # Validate the injected clock using the existing report contract.
        StabilizationReport(
            as_of_utc=as_of_utc,
            node_execution_count=0,
            cutoff_skipped_count=0,
            evaluated_nodes=(),
        )
        if not isinstance(cutoff, bool):
            raise FeatureIntegrityError("cutoff must be boolean")
        if self._as_of_utc is not None and as_of_utc < self._as_of_utc:
            raise FeatureIntegrityError("as_of_utc cannot move backwards")
        if self._stabilizing:
            raise FeatureIntegrityError("stabilization is already active")
        unknown = set(roots) - set(self._roots)
        if unknown:
            raise FeatureIntegrityError(f"unknown root ids: {sorted(unknown)}")
        missing = set(self._roots) - set(roots) - set(self._values)
        if missing:
            raise FeatureIntegrityError(f"initial roots missing: {sorted(missing)}")

        values = dict(self._values)
        encoded = dict(self._bytes)
        supplied = {key: _copy_value(roots[key]) for key in sorted(roots)}
        seeds = tuple(sorted(roots)) if cutoff else tuple(sorted(self._definitions))
        dirty: set[str] = set(seeds)
        pending = list(seeds)
        while pending:
            for dependent in self._dependents[pending.pop()]:
                if dependent not in dirty:
                    dirty.add(dependent)
                    pending.append(dependent)
        ready = [(self._heights[key], key) for key in seeds]
        heapq.heapify(ready)
        queued = set(seeds)
        evaluated: list[str] = []
        self._stabilizing = True
        try:
            while ready:
                _, node_id = heapq.heappop(ready)
                definition = self._definitions[node_id]
                if definition.evaluate is None:
                    value = supplied.get(node_id, values.get(node_id))
                    if value is None:
                        raise FeatureIntegrityError(f"missing root: {node_id}")
                else:
                    inputs = MappingProxyType(
                        {
                            dep: _copy_value(values[dep])
                            for dep in definition.dependencies
                        }
                    )
                    value = definition.evaluate(inputs)
                if node_id in values and type(value) is not type(values[node_id]):
                    raise FeatureIntegrityError(
                        f"node output model type changed: {node_id}"
                    )
                payload = _canonical_bytes(value)
                changed = encoded.get(node_id) != payload
                values[node_id] = _copy_value(value)
                encoded[node_id] = payload
                evaluated.append(node_id)
                if changed or not cutoff:
                    for dependent in self._dependents[node_id]:
                        if dependent in dirty and dependent not in queued:
                            queued.add(dependent)
                            heapq.heappush(ready, (self._heights[dependent], dependent))
        finally:
            self._stabilizing = False

        report = StabilizationReport(
            as_of_utc=as_of_utc,
            node_execution_count=len(evaluated),
            cutoff_skipped_count=len(dirty) - len(evaluated),
            evaluated_nodes=tuple(evaluated),
        )
        outputs = MappingProxyType(
            {key: _copy_value(values[key]) for key in sorted(values)}
        )
        self._values, self._bytes, self._as_of_utc = values, encoded, as_of_utc
        return StabilizationResult(
            outputs, MappingProxyType(dict(sorted(encoded.items()))), report
        )

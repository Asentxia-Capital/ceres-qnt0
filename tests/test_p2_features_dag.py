"""Synthetic DAG compilation, cutoff, and replay identity obligations."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from p2_features_fixtures import (
    BASE_NS,
    make_authenticator,
    make_config,
    make_disposition,
    make_quote_body,
    make_storage_record,
)
from pydantic import model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal
from ceres_features.canonical import inputs_sha256
from ceres_features.config import config_sha256
from ceres_features.dag import FeatureDAG, FeatureGraphCycleError, RootNode
from ceres_features.models import (
    FeatureIntegrityError,
    FeatureValue,
    build_market_state,
)
from ceres_features.watermark import (
    FeatureCheckpoint,
    admit,
    admit_next,
    open_checkpoint,
    seal_checkpoint,
)

P2_FEATURES_04 = pytest.mark.__getattr__("P2-FEATURES-04")
P2_FEATURES_05 = pytest.mark.__getattr__("P2-FEATURES-05")


class SyntheticModel(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"


class Number(SyntheticModel):
    value: ExactDecimal
    reasons: tuple[str, ...] = ()


class Clock(SyntheticModel):
    as_of_utc: int


@dataclass(frozen=True)
class Node:
    node_id: str
    dependencies: tuple[str, ...]
    calculate: Callable[[Mapping[str, CeresBaseModel]], CeresBaseModel]

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> CeresBaseModel:
        return self.calculate(inputs)


def sum_inputs(inputs):
    return Number(value=sum((v.value for v in inputs.values()), Decimal(0)))


def scalar_graph():
    return FeatureDAG(
        [
            RootNode("a"),
            RootNode("b"),
            Node("sum", ("a", "b"), sum_inputs),
            Node("sink", ("sum",), sum_inputs),
        ]
    )


@P2_FEATURES_04
def test_kahn_compile_heights_deterministic_heap_and_diamond_once():
    nodes = {
        "a": RootNode("a"),
        "z": RootNode("z"),
        "b": Node("b", ("a",), sum_inputs),
        "c": Node("c", ("z",), sum_inputs),
        "d": Node("d", ("a", "b", "c"), sum_inputs),
    }
    graph = FeatureDAG([nodes[k] for k in reversed(nodes)])
    # Compile uses node_id; stabilization uses (height, node_id).
    assert graph.compiled_nodes == ("a", "b", "z", "c", "d")
    assert dict(graph.heights) == {"a": 0, "b": 1, "z": 0, "c": 1, "d": 2}
    result = graph.stabilize(
        {"z": Number(value=Decimal(2)), "a": Number(value=Decimal(1))},
        as_of_utc=BASE_NS,
    )
    assert result.report.evaluated_nodes == ("a", "z", "b", "c", "d")
    assert (
        result.report.node_execution_count
        == len(set(result.report.evaluated_nodes))
        == 5
    )
    assert result.outputs["d"].value == 4
    with pytest.raises(TypeError):
        graph.heights["a"] = 7


@P2_FEATURES_04
@pytest.mark.parametrize("cycle", [("a",), ("a", "b")])
def test_cycles_name_residual_nodes(cycle):
    nodes = [
        Node(key, (cycle[(i + 1) % len(cycle)],), sum_inputs)
        for i, key in enumerate(cycle)
    ]
    nodes += [RootNode("root"), Node("downstream", ("a",), sum_inputs)]
    with pytest.raises(FeatureGraphCycleError) as exc:
        FeatureDAG(nodes)
    assert exc.value.residual_nodes == tuple(sorted((*cycle, "downstream")))
    assert all(key in str(exc.value) for key in exc.value.residual_nodes)


@P2_FEATURES_04
def test_height_boundary_and_bad_definitions():
    nodes = [RootNode("n0")]
    nodes += [Node(f"n{i}", (f"n{i - 1}",), sum_inputs) for i in range(1, 129)]
    assert FeatureDAG(nodes).heights["n128"] == 128
    with pytest.raises(FeatureIntegrityError, match="height"):
        FeatureDAG([*nodes, Node("n129", ("n128",), sum_inputs)])
    for bad in (
        [],
        [RootNode("")],
        [RootNode("a"), RootNode("a")],
        [Node("a", (), sum_inputs)],
        [Node("a", ("unknown",), sum_inputs)],
        [RootNode("a"), Node("b", ("a", "a"), sum_inputs)],
    ):
        with pytest.raises(FeatureIntegrityError):
            FeatureDAG(bad)


@P2_FEATURES_04
def test_cutoff_requires_exact_bytes_and_telemetry_is_separate():
    graph = scalar_graph()
    first = graph.stabilize(
        {"a": Number(value=Decimal("1.0")), "b": Number(value=Decimal(2))},
        as_of_utc=BASE_NS,
    )
    unchanged = graph.stabilize(
        {"a": Number(value=Decimal("1.0"))}, as_of_utc=BASE_NS + 1
    )
    assert unchanged.report.evaluated_nodes == ("a",)
    assert unchanged.report.cutoff_skipped_count == 2
    assert unchanged.canonical_bytes == first.canonical_bytes
    assert unchanged.sha256("sink") == first.sha256("sink")
    tiny = graph.stabilize(
        {"a": Number(value=Decimal("1.0000000000001"))}, as_of_utc=BASE_NS + 2
    )
    assert tiny.report.evaluated_nodes == ("a", "sum", "sink")
    changed_reason = graph.stabilize(
        {"a": Number(value=Decimal("1.0000000000001"), reasons=("STALE",))},
        as_of_utc=BASE_NS + 3,
    )
    assert changed_reason.report.evaluated_nodes == ("a", "sum")
    assert changed_reason.report.cutoff_skipped_count == 1
    assert changed_reason.canonical_bytes["a"] != tiny.canonical_bytes["a"]
    full = graph.stabilize({}, as_of_utc=BASE_NS + 3, cutoff=False)
    assert full.report.node_execution_count == 4
    assert full.canonical_bytes == changed_reason.canonical_bytes
    assert b"node_execution_count" not in full.canonical_bytes["sink"]
    assert graph.stabilize({}, as_of_utc=BASE_NS + 4).report.node_execution_count == 0


@P2_FEATURES_04
def test_reconvergent_changes_stop_only_after_every_parent_is_ready():
    graph = scalar_graph()
    graph.stabilize(
        {"a": Number(value=Decimal(1)), "b": Number(value=Decimal(2))},
        as_of_utc=BASE_NS,
    )
    result = graph.stabilize(
        {"a": Number(value=Decimal(2)), "b": Number(value=Decimal(1))},
        as_of_utc=BASE_NS + 1,
    )
    assert result.report.evaluated_nodes == ("a", "b", "sum")
    assert result.report.cutoff_skipped_count == 1
    assert result.outputs["sink"].value == 3


@P2_FEATURES_04
def test_input_validation_and_failed_evaluation_is_atomic():
    fail = [False]

    def compute(inputs):
        if fail[0]:
            raise RuntimeError("synthetic failure")
        return sum_inputs(inputs)

    graph = FeatureDAG([RootNode("root"), Node("sink", ("root",), compute)])
    with pytest.raises(FeatureIntegrityError, match="missing"):
        graph.stabilize({}, as_of_utc=BASE_NS)
    initial = graph.stabilize({"root": Number(value=Decimal(1))}, as_of_utc=BASE_NS)
    with pytest.raises(FeatureIntegrityError, match="unknown"):
        graph.stabilize({"sink": Number(value=Decimal(2))}, as_of_utc=BASE_NS)
    fail[0] = True
    with pytest.raises(RuntimeError, match="synthetic failure"):
        graph.stabilize({"root": Number(value=Decimal(9))}, as_of_utc=BASE_NS + 1)
    assert (
        graph.stabilize({}, as_of_utc=BASE_NS).canonical_bytes
        == initial.canonical_bytes
    )
    with pytest.raises(FeatureIntegrityError, match="backwards"):
        graph.stabilize({}, as_of_utc=BASE_NS - 1)


@P2_FEATURES_04
def test_models_and_mutable_nested_fields_cannot_poison_the_cache():
    class Nested(SyntheticModel):
        items: list[int]

    graph = FeatureDAG([RootNode("root")])
    source = Nested(items=[1])
    first = graph.stabilize({"root": source}, as_of_utc=BASE_NS)
    source.items.append(2)
    first.outputs["root"].items.append(3)
    assert graph.stabilize({}, as_of_utc=BASE_NS).outputs["root"].items == [1]
    with pytest.raises(FeatureIntegrityError, match="CERES model"):
        graph.stabilize({"root": 1}, as_of_utc=BASE_NS)


@P2_FEATURES_04
def test_non_idempotent_model_copy_is_rejected_atomically():
    class Drifting(SyntheticModel):
        value: int

        @model_validator(mode="after")
        def change_value(self):
            object.__setattr__(self, "value", self.value + 1)
            return self

    graph = FeatureDAG([RootNode("root")])
    first = graph.stabilize({"root": Number(value=Decimal(1))}, as_of_utc=BASE_NS)
    with pytest.raises(FeatureIntegrityError, match="roundtrip"):
        graph.stabilize({"root": Drifting(value=0)}, as_of_utc=BASE_NS + 1)
    assert (
        graph.stabilize({}, as_of_utc=BASE_NS).canonical_bytes == first.canonical_bytes
    )


@P2_FEATURES_04
def test_g2_diamond_leaves_unchanged_join_unevaluated():
    calls = []

    def divide(inputs):
        return Number(value=inputs["x"].value // 5)

    def join(inputs):
        calls.append("join")
        return sum_inputs(inputs)

    graph = FeatureDAG(
        [
            RootNode("x"),
            Node("left", ("x",), divide),
            Node("right", ("x",), divide),
            Node("join", ("left", "right"), join),
        ]
    )
    first = graph.stabilize({"x": Number(value=Decimal(10))}, as_of_utc=BASE_NS)
    second = graph.stabilize({"x": Number(value=Decimal(11))}, as_of_utc=BASE_NS + 1)
    assert calls == ["join"]
    assert second.report.evaluated_nodes == ("x", "left", "right")
    assert second.report.cutoff_skipped_count == 1
    assert first.canonical_bytes["join"] == second.canonical_bytes["join"]


@P2_FEATURES_04
def test_equal_bytes_from_different_model_types_cannot_hide_a_change():
    class OtherNumber(Number):
        pass

    graph = scalar_graph()
    first = graph.stabilize(
        {"a": Number(value=Decimal(1)), "b": Number(value=Decimal(2))},
        as_of_utc=BASE_NS,
    )
    with pytest.raises(FeatureIntegrityError, match="model type"):
        graph.stabilize({"a": OtherNumber(value=Decimal(1))}, as_of_utc=BASE_NS + 1)
    assert (
        graph.stabilize({}, as_of_utc=BASE_NS).canonical_bytes == first.canonical_bytes
    )


def replay_fixture(values):
    dispositions, bodies = [], {}
    for i, value in enumerate(values):
        record = make_storage_record(
            record_id=f"event:{i}",
            sequence_number=i + 1,
            available_time_utc=BASE_NS + (i + 1) * 10,
        )
        dispositions.append(make_disposition(record))
        bodies[(record.source, record.record_type, record.record_id, 0)] = (
            make_quote_body(
                record_id=record.record_id, bid=str(value), ask=str(value + 1)
            )
        )
    n = len(values)
    # The last original stays retained; the first may already have been evicted.
    for offset, target in enumerate((n - 1, 0), 1):
        original = dispositions[target].storage_record
        record = original.model_copy(
            update={"revision": 1, "available_time_utc": BASE_NS + (n + offset) * 10}
        )
        dispositions.append(
            make_disposition(record, classifications=("accepted", "correction"))
        )
        bodies[(record.source, record.record_type, record.record_id, 1)] = (
            make_quote_body(
                record_id=record.record_id,
                revision=1,
                bid=str(values[target] + 7),
                ask=str(values[target] + 8),
            )
        )
    for offset, classification in enumerate(("duplicate", "late-arrival"), 3):
        record = make_storage_record(
            record_id=f"event:ignored{offset}",
            sequence_number=n + offset,
            available_time_utc=BASE_NS + (n + offset) * 10,
        )
        dispositions.append(make_disposition(record, classifications=(classification,)))
    future = make_storage_record(
        record_id="event:future",
        sequence_number=n + 8,
        available_time_utc=BASE_NS + (n + 8) * 10,
    )
    dispositions.append(make_disposition(future))
    bodies[(future.source, future.record_type, future.record_id, 0)] = make_quote_body(
        record_id=future.record_id, bid="99999", ask="100000"
    )
    return dispositions, bodies


def replay_graph(config):
    def fold_sum(inputs):
        batch = inputs["stream"]
        return Number(
            value=sum(
                (obs.body.bid for log in batch.logs for obs in log.observations),
                Decimal(0),
            )
        )

    def bucket(inputs):
        return Number(value=inputs["sum"].value // 10)

    def assemble(inputs):
        batch = inputs["stream"]
        clock = inputs["as_of_clock"].as_of_utc
        assert batch.as_of_utc == clock
        observations = [obs for log in batch.logs for obs in log.observations]
        reasons = tuple(
            sorted(
                {
                    reason
                    for stream in batch.watermark.streams
                    for reason in stream.degraded_reasons
                }
            )
        )
        features = tuple(
            FeatureValue(
                name=name,
                status="OK",
                value=inputs[node].value,
                fresh_until_utc=clock + 1000,
            )
            for name, node in (("price.bucket", "bucket"), ("price.sum", "sum"))
        )
        return build_market_state(
            feature_version=config.feature_version,
            config_sha256=config_sha256(config),
            as_of_utc=clock,
            primary_symbol="SPX",
            session="unknown",
            watermark=batch.watermark,
            sentinel_status="GREEN",
            tradability="degraded" if reasons else "active",
            abstain_reasons=reasons,
            features=features,
            valid_until_utc=clock + 1000,
            registry_revisions=("registry:synthetic",),
            inputs_sha256=inputs_sha256(observations),
        )

    nodes = {
        "stream": RootNode("stream"),
        "as_of_clock": RootNode("as_of_clock"),
        "sum": Node("sum", ("stream",), fold_sum),
        "bucket": Node("bucket", ("sum",), bucket),
        "state": Node("state", ("stream", "as_of_clock", "sum", "bucket"), assemble),
    }
    # Exercise hash-seed-sensitive construction; the compiler must normalize it.
    return FeatureDAG([nodes[key] for key in set(nodes)])


def root_values(batch):
    return {"stream": batch, "as_of_clock": Clock(as_of_utc=batch.as_of_utc)}


def compare_results(*results):
    expected = results[0]
    for result in results[1:]:
        assert result.canonical_bytes == expected.canonical_bytes
        assert (
            result.outputs["state"].state_sha256
            == expected.outputs["state"].state_sha256
        )
        assert result.sha256("state") == expected.sha256("state")


@P2_FEATURES_05
@settings(max_examples=40, deadline=None)
@given(
    values=st.lists(st.integers(1, 100), min_size=3, max_size=7),
    schedule=st.sets(st.integers(0, 10)),
    retention=st.integers(1, 9),
    data=st.data(),
)
def test_incremental_cutoff_full_and_cold_identity(values, schedule, retention, data):
    dispositions, bodies = replay_fixture(values)
    config = make_config(max_retained_observations_per_stream=retention)
    incremental, full = replay_graph(config), replay_graph(config)
    steps = sorted({0, len(values) + 4, *(t for t in schedule if t <= len(values) + 4)})
    prior = None
    for step in steps:
        as_of = BASE_NS + step * 10
        buffer = data.draw(st.permutations(dispositions))
        prior = admit_next(prior, [buffer], bodies, as_of_utc=as_of, config=config)
        cold_batch = admit([dispositions], bodies, as_of_utc=as_of, config=config)
        result = incremental.stabilize(root_values(prior), as_of_utc=as_of)
        all_nodes = full.stabilize(root_values(prior), as_of_utc=as_of, cutoff=False)
        cold = replay_graph(config).stabilize(root_values(cold_batch), as_of_utc=as_of)
        compare_results(result, all_nodes, cold)
        # Accepted future observations cannot affect the visible state.
        no_future = admit([dispositions[:-1]], bodies, as_of_utc=as_of, config=config)
        compare_results(
            result,
            replay_graph(config).stabilize(root_values(no_future), as_of_utc=as_of),
        )
        admitted_only = [d for d in dispositions if "accepted" in d.classifications]
        without_ignored = admit([admitted_only], bodies, as_of_utc=as_of, config=config)
        clean = replay_graph(config).stabilize(
            root_values(without_ignored), as_of_utc=as_of
        )
        assert result.canonical_bytes["state"] == clean.canonical_bytes["state"]


@P2_FEATURES_05
@pytest.mark.parametrize("retention", [1, 2, 8])
def test_checkpoint_resume_at_every_split_and_correction_visibility(retention):
    values = [1, 3, 5, 7]
    dispositions, bodies = replay_fixture(values)
    config = make_config(max_retained_observations_per_stream=retention)
    end = BASE_NS + 80
    batch = admit([dispositions], bodies, as_of_utc=end, config=config)
    expected = replay_graph(config).stabilize(root_values(batch), as_of_utc=end)
    for step in range(9):
        as_of = BASE_NS + step * 10
        prefix = admit([dispositions], bodies, as_of_utc=as_of, config=config)
        graph = replay_graph(config)
        graph.stabilize(root_values(prefix), as_of_utc=as_of)
        checkpoint = seal_checkpoint(
            prefix, config, ("registry:synthetic",), make_authenticator()
        )
        restored = open_checkpoint(
            FeatureCheckpoint.model_validate_json(checkpoint.model_dump_json()),
            config,
            ("registry:synthetic",),
            make_authenticator(),
        )
        resumed = admit_next(
            restored, [dispositions], bodies, as_of_utc=end, config=config
        )
        compare_results(
            expected,
            graph.stabilize(root_values(resumed), as_of_utc=end),
            replay_graph(config).stabilize(root_values(resumed), as_of_utc=end),
        )
    before = admit([dispositions], bodies, as_of_utc=BASE_NS + 40, config=config)
    after = admit([dispositions], bodies, as_of_utc=BASE_NS + 50, config=config)
    assert before.logs[0].observations[-1].revision == 0
    assert after.logs[0].observations[-1].revision == 1
    assert after.logs[0].observations[-1].slot == before.logs[0].observations[-1].slot
    assert (
        batch.ignored_counts["duplicate"] == batch.ignored_counts["late-arrival"] == 1
    )
    if retention < len(values):
        assert batch.watermark.streams[0].dropped_correction_count == 1


def _identity_payload():
    dispositions, bodies = replay_fixture([2, 4, 6, 8])
    config = make_config(max_retained_observations_per_stream=2)
    graph, prior = replay_graph(config), None
    for step in (1, 3, 5, 8):
        as_of = BASE_NS + step * 10
        prior = admit_next(
            prior,
            [list(reversed(dispositions))],
            bodies,
            as_of_utc=as_of,
            config=config,
        )
        result = graph.stabilize(root_values(prior), as_of_utc=as_of)
    cold_batch = admit([dispositions], bodies, as_of_utc=as_of, config=config)
    compare_results(
        result, replay_graph(config).stabilize(root_values(cold_batch), as_of_utc=as_of)
    )
    raw = result.canonical_bytes["state"]
    return json.dumps(
        {
            "bytes": raw.decode(),
            "sha256": hashlib.sha256(raw).hexdigest(),
            "state_sha256": result.outputs["state"].state_sha256,
        },
        sort_keys=True,
    )


@P2_FEATURES_04
@P2_FEATURES_05
def test_two_pythonhashseed_processes_match_incremental_and_cold():
    root = Path(__file__).resolve().parents[1]
    code = (
        "import runpy; ns=runpy.run_path('tests/test_p2_features_dag.py'); "
        "print(ns['_identity_payload']())"
    )
    outputs = []
    for seed in ("0", "4242"):
        env = {
            **os.environ,
            "PYTHONHASHSEED": seed,
            "PYTHONPATH": os.pathsep.join((str(root / "src"), str(root / "tests"))),
        }
        outputs.append(
            subprocess.check_output(
                [sys.executable, "-c", code], cwd=root, env=env, text=True, timeout=60
            )
        )
    assert outputs[0] == outputs[1] == _identity_payload() + "\n"


@P2_FEATURES_04
def test_bare_string_dependencies_are_rejected():
    with pytest.raises(FeatureIntegrityError, match="sequence"):
        FeatureDAG([RootNode("a"), RootNode("b"), Node("c", "ab", sum_inputs)])


@P2_FEATURES_04
def test_non_finite_float_output_is_integrity_error_and_atomic():
    class Floaty(SyntheticModel):
        x: float

    graph = FeatureDAG([RootNode("root")])
    first = graph.stabilize({"root": Floaty(x=1.0)}, as_of_utc=BASE_NS)
    with pytest.raises(FeatureIntegrityError, match="canonical JSON"):
        graph.stabilize({"root": Floaty(x=float("nan"))}, as_of_utc=BASE_NS + 1)
    assert (
        graph.stabilize({}, as_of_utc=BASE_NS).canonical_bytes == first.canonical_bytes
    )


@P2_FEATURES_04
def test_reentrant_stabilize_and_non_bool_cutoff_are_rejected():
    holder: dict[str, FeatureDAG] = {}
    reenter = [True]

    def compute(inputs):
        if reenter[0]:
            holder["graph"].stabilize({}, as_of_utc=BASE_NS + 9)
        return sum_inputs(inputs)

    graph = FeatureDAG([RootNode("root"), Node("sink", ("root",), compute)])
    holder["graph"] = graph
    with pytest.raises(FeatureIntegrityError, match="already active"):
        graph.stabilize({"root": Number(value=Decimal(1))}, as_of_utc=BASE_NS)
    reenter[0] = False  # the guard must have been released
    graph.stabilize({"root": Number(value=Decimal(1))}, as_of_utc=BASE_NS)
    with pytest.raises(FeatureIntegrityError, match="cutoff"):
        graph.stabilize({}, as_of_utc=BASE_NS, cutoff=1)  # type: ignore[arg-type]

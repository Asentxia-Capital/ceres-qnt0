"""V2.1 Task 2 purpose-based data authorization (fail-closed)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from ceres_contracts import (
    EntitlementRegistry,
    ProviderEntitlement,
    SourceCapabilityMatrix,
    load_yaml_model,
)
from ceres_contracts.provider_governance import (
    ARTIFACT_CLASSES,
    PURPOSE_ARTIFACT_CLASS,
    PURPOSE_GOVERNANCE_VERSION,
    PURPOSES,
    PurposeGrant,
    PurposePolicyExtension,
    authorize_join,
    authorize_use,
    require_authorized_use,
)

CONFIG_DIR = Path(__file__).parents[1] / "config"
REVIEWED = 1797206400000000000  # 2026-12-14T00:00Z
EXPIRES = 1828742400000000000  # 2027-12-14T00:00Z
AS_OF = REVIEWED + 86_400 * 10**9
EVIDENCE = ("Owner-confirmed test evidence (synthetic).",)


def purpose_artifact(entitlement: object, purpose: str) -> str:
    mapped = PURPOSE_ARTIFACT_CLASS.get(purpose)
    if mapped is not None:
        return mapped
    return getattr(entitlement, "data_classification", "raw-provider")


def make_entitlement(**overrides: Any) -> ProviderEntitlement:
    payload: dict[str, Any] = {
        "schema_version": "1.0.0",
        "entitlement_policy": "entitlement:synthetic-open",
        "source": "synthetic-open",
        "tier": "test",
        "data_classification": "normalized",
        "delivery_mode": "live",
        "delay_seconds": 0,
        "trading": "forbidden",
        "storage_right": "allowed",
        "display_right": "allowed",
        "retention_right": "allowed",
        "redistribution_right": "allowed",
        "provider_payload_right": "denied",
        "retention_days": 30,
        "rate_limits": ("test only",),
        "live_history_schema_consistent": "yes",
        "verification_status": "owner-confirmed",
        "evidence_refs": EVIDENCE,
        "reviewed_at_utc": REVIEWED,
        "expires_at_utc": EXPIRES,
    }
    payload.update(overrides)
    if str(payload["data_classification"]).startswith("raw-"):
        payload["redistribution_right"] = "denied"
    return ProviderEntitlement.model_validate(payload)


def make_grant(purpose: str, **overrides: Any) -> PurposeGrant:
    mapped = PURPOSE_ARTIFACT_CLASS.get(purpose) or "normalized"
    payload: dict[str, Any] = {
        "schema_version": PURPOSE_GOVERNANCE_VERSION,
        "entitlement_policy": "entitlement:synthetic-open",
        "source": "synthetic-open",
        "purpose": purpose,
        "artifact_classes": (mapped,),
        "decision": "allowed",
        "verification_status": "owner-confirmed",
        "evidence_refs": EVIDENCE,
        "reviewed_at_utc": REVIEWED,
        "expires_at_utc": EXPIRES,
        "revoked_at_utc": None,
    }
    payload.update(overrides)
    return PurposeGrant.model_validate(payload)


def make_extension(
    grants: tuple[PurposeGrant, ...], **overrides: Any
) -> PurposePolicyExtension:
    payload: dict[str, Any] = {
        "schema_version": PURPOSE_GOVERNANCE_VERSION,
        "grants": grants,
        "revoked_entitlement_policies": (),
    }
    payload.update(overrides)
    return PurposePolicyExtension.model_validate(payload)


def operational_registry() -> EntitlementRegistry:
    return load_yaml_model(CONFIG_DIR / "entitlements.yaml", EntitlementRegistry)


def operational_capabilities() -> SourceCapabilityMatrix:
    return load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml", SourceCapabilityMatrix
    )


def call(
    entitlement: ProviderEntitlement | None,
    purpose: str,
    *,
    as_of: Any = AS_OF,
    artifact_class: str | None = None,
    **kwargs: Any,
):
    if artifact_class is None:
        artifact_class = purpose_artifact(entitlement, purpose)
    return authorize_use(
        entitlement,
        purpose,
        as_of,
        artifact_class if artifact_class is not None else "raw-provider",
        **kwargs,
    )


# --- taxonomy -------------------------------------------------------------


def test_purpose_taxonomy_is_explicit_and_complete() -> None:
    assert PURPOSES == (
        "local_compute",
        "display",
        "store_retain",
        "research",
        "derived_use",
        "model_export_training",
        "redistribution",
    )
    assert set(PURPOSE_ARTIFACT_CLASS) == set(PURPOSES)
    assert {
        value for value in PURPOSE_ARTIFACT_CLASS.values() if value is not None
    } <= set(ARTIFACT_CLASSES)


def test_open_synthetic_entitlement_allows_v1_backed_purposes() -> None:
    for purpose in ("display", "store_retain", "redistribution"):
        decision = call(make_entitlement(data_classification="reference"), purpose)
        assert decision.allowed is True, purpose
        assert decision.reason_code == "allowed"
        assert decision.schema_version == PURPOSE_GOVERNANCE_VERSION


# --- v1 rights: unknown / denied ------------------------------------------


@pytest.mark.parametrize(
    ("purpose", "field", "right", "reason"),
    [
        ("display", "display_right", "unknown", "purpose-right-unknown"),
        ("display", "display_right", "denied", "purpose-right-denied"),
        ("store_retain", "storage_right", "unknown", "purpose-right-unknown"),
        ("store_retain", "storage_right", "denied", "purpose-right-denied"),
        ("redistribution", "redistribution_right", "denied", "purpose-right-denied"),
    ],
)
def test_v1_right_unknown_or_denied_fails_closed(
    purpose: str, field: str, right: str, reason: str
) -> None:
    overrides: dict[str, Any] = {field: right}
    if field == "storage_right":
        overrides.update(retention_right="denied", retention_days=None)
    decision = call(make_entitlement(**overrides), purpose)
    assert decision.allowed is False
    assert decision.reason_code == reason


def test_store_retain_requires_retention_right() -> None:
    entitlement = make_entitlement(retention_right="denied", retention_days=None)
    decision = call(entitlement, "store_retain")
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-denied"


def test_display_right_does_not_imply_other_purposes() -> None:
    entitlement = make_entitlement()
    for purpose in (
        "local_compute",
        "research",
        "derived_use",
        "model_export_training",
    ):
        decision = call(entitlement, purpose)
        assert decision.allowed is False, purpose
        assert decision.reason_code == "purpose-right-missing"


# --- explicit purpose grants ----------------------------------------------


@pytest.mark.parametrize(
    "purpose",
    ["local_compute", "research", "derived_use", "model_export_training"],
)
def test_explicit_purpose_grant_allows(purpose: str) -> None:
    extension = make_extension((make_grant(purpose),))
    decision = call(make_entitlement(), purpose, purpose_policy=extension)
    assert decision.allowed is True
    assert decision.reason_code == "allowed"


def test_grant_for_other_source_or_purpose_does_not_apply() -> None:
    other_source = make_grant(
        "research",
        entitlement_policy="entitlement:other",
        source="other",
    )
    other_purpose = make_grant("local_compute")
    for grants in ((other_source,), (other_purpose,)):
        decision = call(
            make_entitlement(), "research", purpose_policy=make_extension(grants)
        )
        assert decision.allowed is False
        assert decision.reason_code == "purpose-right-missing"


@pytest.mark.parametrize(
    ("grant_overrides", "reason"),
    [
        ({"decision": "denied"}, "purpose-right-denied"),
        ({"decision": "unknown"}, "purpose-right-unknown"),
        ({"revoked_at_utc": AS_OF - 1}, "entitlement-revoked"),
        ({"expires_at_utc": AS_OF}, "entitlement-expired"),
        ({"verification_status": "todo-verify"}, "entitlement-unverified"),
        ({"verification_status": "proposal"}, "entitlement-unverified"),
        ({"artifact_classes": ("derived",)}, "artifact-class-not-granted"),
    ],
)
def test_bad_grants_fail_closed(grant_overrides: dict[str, Any], reason: str) -> None:
    extension = make_extension((make_grant("research", **grant_overrides),))
    decision = call(make_entitlement(), "research", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == reason


def test_grant_cannot_override_denied_v1_redistribution() -> None:
    entitlement = make_entitlement(
        data_classification="reference", redistribution_right="denied"
    )
    extension = make_extension((make_grant("redistribution"),))
    decision = call(entitlement, "redistribution", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-denied"


def test_grant_reviewed_in_future_fails_closed() -> None:
    extension = make_extension((make_grant("research", reviewed_at_utc=AS_OF + 1),))
    decision = call(make_entitlement(), "research", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-not-yet-effective"


def test_conflicting_grants_most_restrictive_wins() -> None:
    extension = make_extension(
        (make_grant("research"), make_grant("research", decision="denied"))
    )
    decision = call(make_entitlement(), "research", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-denied"


def test_grant_requires_evidence_and_valid_window() -> None:
    with pytest.raises(ValueError):
        make_grant("research", evidence_refs=())
    with pytest.raises(ValueError):
        make_grant("research", expires_at_utc=REVIEWED)


def test_extension_rejects_unknown_version_and_fields() -> None:
    with pytest.raises(ValueError):
        make_extension((), schema_version="1.0.0")
    with pytest.raises(ValueError):
        PurposePolicyExtension.model_validate(
            {
                "schema_version": PURPOSE_GOVERNANCE_VERSION,
                "grants": (),
                "revoked_entitlement_policies": (),
                "extra": True,
            }
        )


# --- entitlement lifecycle ------------------------------------------------


def test_missing_entitlement_fails_closed() -> None:
    decision = call(None, "display")
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-missing"


def test_non_entitlement_object_fails_closed() -> None:
    decision = call({"display_right": "allowed"}, "display")  # type: ignore[arg-type]
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-invalid"


def test_expired_entitlement_fails_closed_at_boundary() -> None:
    entitlement = make_entitlement()
    assert call(entitlement, "display", as_of=EXPIRES - 1).allowed is True
    decision = call(entitlement, "display", as_of=EXPIRES)
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-expired"


def test_not_yet_reviewed_entitlement_fails_closed() -> None:
    decision = call(make_entitlement(), "display", as_of=REVIEWED - 1)
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-not-yet-effective"


@pytest.mark.parametrize("status", ["proposal", "todo-verify"])
def test_unverified_entitlement_fails_closed(status: str) -> None:
    decision = call(make_entitlement(verification_status=status), "display")
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-unverified"


def test_revoked_entitlement_fails_closed() -> None:
    extension = make_extension(
        (), revoked_entitlement_policies=("entitlement:synthetic-open",)
    )
    decision = call(make_entitlement(), "display", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-revoked"


# --- invalid inputs -------------------------------------------------------


@pytest.mark.parametrize(
    "as_of",
    [
        datetime(2026, 12, 20),  # naive
        datetime(2026, 12, 20, tzinfo=UTC),  # not canonical ns int
        "1797206400000000000",
        1797206400.0,
        True,
        -1,
        2**63,
        None,
    ],
)
def test_invalid_as_of_fails_closed(as_of: Any) -> None:
    decision = call(make_entitlement(), "display", as_of=as_of)
    assert decision.allowed is False
    assert decision.reason_code == "as-of-invalid"


@pytest.mark.parametrize("purpose", ["trading", "DISPLAY", "", None, 3])
def test_unknown_purpose_fails_closed(purpose: Any) -> None:
    decision = call(make_entitlement(), purpose)
    assert decision.allowed is False
    assert decision.reason_code == "purpose-unknown"


@pytest.mark.parametrize("artifact_class", ["raw", "", None, "RAW-PROVIDER"])
def test_unknown_artifact_class_fails_closed(artifact_class: Any) -> None:
    decision = authorize_use(make_entitlement(), "display", AS_OF, artifact_class)
    assert decision.allowed is False
    assert decision.reason_code == "artifact-class-unknown"


def test_artifact_class_must_match_purpose() -> None:
    decision = authorize_use(make_entitlement(), "derived_use", AS_OF, "raw-provider")
    assert decision.allowed is False
    assert decision.reason_code == "artifact-class-mismatch"


def test_raw_artifact_must_match_raw_classification() -> None:
    decision = authorize_use(
        make_entitlement(data_classification="reference"),
        "display",
        AS_OF,
        "raw-provider",
    )
    assert decision.allowed is False
    assert decision.reason_code == "artifact-class-mismatch"
    ok = authorize_use(
        make_entitlement(
            data_classification="raw-opra",
            source="opra-x",
            entitlement_policy="entitlement:opra-x",
        ),
        "display",
        AS_OF,
        "raw-opra",
    )
    assert ok.allowed is True


def test_raw_artifact_redistribution_always_denied() -> None:
    entitlement = make_entitlement(data_classification="raw-provider")
    decision = call(entitlement, "redistribution")
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-denied"


# --- delayed-as-live ------------------------------------------------------


@pytest.mark.parametrize("purpose", ["display", "local_compute"])
def test_delayed_entitlement_blocks_live_use(purpose: str) -> None:
    entitlement = make_entitlement(delivery_mode="delayed", delay_seconds=900)
    extension = make_extension((make_grant(purpose),))
    decision = call(
        entitlement,
        purpose,
        purpose_policy=extension,
        requested_freshness="live",
    )
    assert decision.allowed is False
    assert decision.reason_code == "delayed-as-live"


@pytest.mark.parametrize(
    "overrides",
    [
        {"delivery_mode": "unknown"},
        {"delivery_mode": "historical"},
        {"delivery_mode": "offline"},
        {"delivery_mode": "mixed"},
    ],
)
def test_non_live_delivery_blocks_live_use(overrides: dict[str, Any]) -> None:
    decision = call(
        make_entitlement(**overrides), "display", requested_freshness="live"
    )
    assert decision.allowed is False
    assert decision.reason_code == "delayed-as-live"


def test_live_entitlement_allows_live_display() -> None:
    decision = call(make_entitlement(), "display", requested_freshness="live")
    assert decision.allowed is True


def test_delayed_use_of_delayed_source_is_not_live_refusal() -> None:
    entitlement = make_entitlement(delivery_mode="delayed", delay_seconds=900)
    decision = call(entitlement, "display", requested_freshness="delayed")
    assert decision.allowed is True


def test_unknown_requested_freshness_fails_closed() -> None:
    for freshness in ("unknown", "realtime", "", 1):
        decision = call(make_entitlement(), "display", requested_freshness=freshness)
        assert decision.allowed is False
        assert decision.reason_code == "freshness-unknown"


def test_instrument_scope_uses_capability_feed_freshness() -> None:
    mixed = next(r for r in operational_registry().records if r.source == "ibkr")
    assert mixed.delivery_mode == "mixed"
    capabilities = operational_capabilities()
    spy = call(
        mixed,
        "display",
        requested_freshness="live",
        instrument="spy",
        capabilities=capabilities,
    )
    # SPY feed is live, but IBKR display right is unknown.
    assert spy.reason_code == "purpose-right-unknown"
    spx = call(
        mixed,
        "display",
        requested_freshness="live",
        instrument="spx",
        capabilities=capabilities,
    )
    assert spx.reason_code == "delayed-as-live"
    missing = call(
        mixed,
        "display",
        requested_freshness="live",
        instrument="qqq",
        capabilities=capabilities,
    )
    assert missing.reason_code == "delayed-as-live"
    no_caps = call(mixed, "display", requested_freshness="live", instrument="spy")
    assert no_caps.reason_code == "delayed-as-live"


# --- real config/entitlements.yaml ----------------------------------------


def test_operational_registry_every_source_every_purpose_fails_closed() -> None:
    registry = operational_registry()
    assert len(registry.records) == 7
    grants = []
    for record in registry.records:
        for purpose in PURPOSES:
            grants.append(
                make_grant(
                    purpose,
                    entitlement_policy=record.entitlement_policy,
                    source=record.source,
                    artifact_classes=ARTIFACT_CLASSES,
                )
            )
    # Even with explicit (hypothetical) grants for every purpose, the real
    # unknown/denied v1 rights and source state keep every decision closed.
    extension = make_extension(tuple(grants))
    for record in registry.records:
        for purpose in PURPOSES:
            for freshness in (None, "live"):
                decision = call(
                    record,
                    purpose,
                    purpose_policy=extension,
                    requested_freshness=freshness,
                )
                assert decision.allowed is False, (
                    record.source,
                    purpose,
                    freshness,
                    decision.reason_code,
                )


def test_operational_moomoo_expiry_is_2027_12_14_utc() -> None:
    moomoo = next(r for r in operational_registry().records if r.source == "moomoo")
    assert moomoo.expires_at_utc == EXPIRES
    assert datetime.fromtimestamp(EXPIRES // 10**9, UTC) == datetime(
        2027, 12, 14, tzinfo=UTC
    )
    before = call(moomoo, "display", as_of=EXPIRES - 1)
    assert before.reason_code == "purpose-right-unknown"
    after = call(moomoo, "display", as_of=EXPIRES)
    assert after.reason_code == "entitlement-expired"


@pytest.mark.parametrize(
    ("source", "purpose", "freshness", "reason"),
    [
        ("moomoo", "display", "live", "purpose-right-unknown"),
        ("moomoo", "store_retain", None, "purpose-right-unknown"),
        ("moomoo", "redistribution", None, "purpose-right-denied"),
        ("moomoo", "local_compute", "live", "purpose-right-unknown"),
        ("ibkr", "display", None, "purpose-right-unknown"),
        ("ibkr", "display", "live", "delayed-as-live"),
        ("thetadata", "display", "live", "delayed-as-live"),
        ("thetadata", "research", None, "purpose-right-unknown"),
        ("fred", "derived_use", "live", "delayed-as-live"),
        ("databento", "display", None, "source-inactive"),
        ("databento", "local_compute", None, "source-inactive"),
        ("unusual-whales", "research", None, "source-inactive"),
        ("benzinga", "display", None, "source-inactive"),
    ],
)
def test_operational_reason_codes(
    source: str, purpose: str, freshness: str | None, reason: str
) -> None:
    record = next(r for r in operational_registry().records if r.source == source)
    decision = call(record, purpose, requested_freshness=freshness)
    assert decision.allowed is False
    assert decision.reason_code == reason


# --- cross-source joins ---------------------------------------------------


def permissive_extension(*sources: tuple[str, str]) -> PurposePolicyExtension:
    grants = []
    for policy, source in sources:
        for purpose in PURPOSES:
            grants.append(
                make_grant(
                    purpose,
                    entitlement_policy=policy,
                    source=source,
                    artifact_classes=ARTIFACT_CLASSES,
                )
            )
    return make_extension(tuple(grants))


OPEN = ("entitlement:synthetic-open", "synthetic-open")
SECOND = ("entitlement:synthetic-second", "synthetic-second")


def second_entitlement(**overrides: Any) -> ProviderEntitlement:
    payload: dict[str, Any] = {
        "entitlement_policy": SECOND[0],
        "source": SECOND[1],
    }
    payload.update(overrides)
    return make_entitlement(**payload)


def test_join_of_two_allowed_sources_is_allowed() -> None:
    decision = authorize_join(
        (make_entitlement(), second_entitlement()),
        "research",
        AS_OF,
        "derived",
        purpose_policy=permissive_extension(OPEN, SECOND),
    )
    assert decision.allowed is True
    assert decision.contributing_sources == ("synthetic-open", "synthetic-second")


def test_join_with_restricted_source_most_restrictive_wins() -> None:
    decision = authorize_join(
        (
            make_entitlement(),
            second_entitlement(display_right="unknown"),
        ),
        "display",
        AS_OF,
        "normalized",
        purpose_policy=permissive_extension(OPEN, SECOND),
    )
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-unknown"
    assert decision.blocking_sources == ("synthetic-second",)


def test_join_with_unverified_source_fails_closed() -> None:
    decision = authorize_join(
        (
            make_entitlement(),
            second_entitlement(verification_status="todo-verify"),
        ),
        "derived_use",
        AS_OF,
        "derived",
        purpose_policy=permissive_extension(OPEN, SECOND),
    )
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-unverified"


def test_join_with_real_restricted_source_fails_closed() -> None:
    uw = next(r for r in operational_registry().records if r.source == "unusual-whales")
    decision = authorize_join(
        (make_entitlement(), uw),
        "research",
        AS_OF,
        "derived",
        purpose_policy=permissive_extension(OPEN, (uw.entitlement_policy, uw.source)),
    )
    assert decision.allowed is False
    assert decision.blocking_sources == ("unusual-whales",)


def test_join_with_missing_entitlement_fails_closed() -> None:
    decision = authorize_join(
        (make_entitlement(), None),
        "display",
        AS_OF,
        "normalized",
        purpose_policy=permissive_extension(OPEN),
    )
    assert decision.allowed is False
    assert decision.reason_code == "entitlement-missing"


def test_join_requires_at_least_two_sources() -> None:
    for inputs in ((), (make_entitlement(),)):
        decision = authorize_join(
            inputs,
            "display",
            AS_OF,
            "normalized",
            purpose_policy=permissive_extension(OPEN),
        )
        assert decision.allowed is False
        assert decision.reason_code == "join-too-few-sources"


def test_join_delayed_member_blocks_live_join() -> None:
    decision = authorize_join(
        (
            make_entitlement(),
            second_entitlement(delivery_mode="delayed", delay_seconds=900),
        ),
        "local_compute",
        AS_OF,
        "normalized",
        purpose_policy=permissive_extension(OPEN, SECOND),
        requested_freshness="live",
    )
    assert decision.allowed is False
    assert decision.reason_code == "delayed-as-live"


# --- enforcement helper ---------------------------------------------------


def test_capability_matrix_cannot_upgrade_non_mixed_delivery() -> None:
    delayed = make_entitlement(
        entitlement_policy="entitlement:ibkr-read-only-backup",
        source="ibkr",
        delivery_mode="delayed",
        delay_seconds=900,
        data_classification="raw-provider",
    )
    decision = call(
        delayed,
        "display",
        requested_freshness="live",
        instrument="spy",
        capabilities=operational_capabilities(),
    )
    assert decision.reason_code == "delayed-as-live"


def test_grant_only_purpose_requires_allowed_storage() -> None:
    entitlement = make_entitlement(
        storage_right="denied",
        retention_right="denied",
        retention_days=None,
    )
    extension = make_extension((make_grant("research"),))
    decision = call(entitlement, "research", purpose_policy=extension)
    assert decision.allowed is False
    assert decision.reason_code == "purpose-right-denied"


def test_invalid_purpose_policy_fails_closed() -> None:
    decision = call(make_entitlement(), "display", purpose_policy={"grants": []})
    assert decision.allowed is False
    assert decision.reason_code == "purpose-policy-invalid"


def test_require_authorized_use_raises_on_refusal() -> None:
    allowed = call(make_entitlement(), "display")
    assert require_authorized_use(allowed) is allowed
    refused = call(make_entitlement(display_right="unknown"), "display")
    with pytest.raises(PermissionError, match="purpose-right-unknown"):
        require_authorized_use(refused)


def test_aware_non_utc_datetime_still_invalid() -> None:
    as_of = datetime(2026, 12, 20, tzinfo=timezone(timedelta(hours=-7)))
    assert call(make_entitlement(), "display", as_of=as_of).reason_code == (
        "as-of-invalid"
    )

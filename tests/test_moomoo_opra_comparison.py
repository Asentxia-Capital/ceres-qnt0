from decimal import Decimal

import pytest

from ceres_feed_moomoo.opra_comparison import (
    ComparisonQuote,
    compare_spxw_quotes,
    spxw_contract_key,
)


def book(**changes):
    return ComparisonQuote(
        **{
            "source": "moomoo",
            "quote_kind": "provider-book",
            "symbol": "US.SPXW261228C7320000",
            "bid": Decimal("2.25"),
            "ask": Decimal("2.35"),
            "bid_size": 3,
            "ask_size": 7,
            "bid_time_utc": 1000,
            "ask_time_utc": 1002,
            "received_utc": 1005,
            **changes,
        }
    )


def reference(**changes):
    return book(
        **{
            "source": "licensed-nbbo",
            "quote_kind": "opra-nbbo",
            "symbol": "O:SPXW261228C07320000",
            "bid_time_utc": 1003,
            "ask_time_utc": 1004,
            "received_utc": 1007,
            **changes,
        }
    )


def compare(candidate):
    return compare_spxw_quotes(
        book(), candidate, as_of_utc=1010, max_quote_age_ns=20, max_side_skew_ns=10
    )


def test_matched_osi_symbols_and_sanitized_top_of_book_evidence():
    assert spxw_contract_key(book().symbol) == spxw_contract_key(reference().symbol)
    match = compare(reference())
    assert match.status == "match" and match.matching_prices and match.matching_sizes
    assert match.max_side_skew_ns == 3
    assert "2.25" not in match.model_dump_json()
    mismatch = compare(reference(ask_size=8))
    assert mismatch.status == "mismatch" and mismatch.matching_prices
    assert not mismatch.matching_sizes


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"quote_kind": "provider-book"}, "INDEPENDENT_OPRA_REQUIRED"),
        ({"source": "MOOMOO"}, "INDEPENDENT_OPRA_REQUIRED"),
        ({"source": "Moomoo "}, "INDEPENDENT_OPRA_REQUIRED"),
        ({"symbol": "O:SPXW261228P07320000"}, "CONTRACT_MISMATCH"),
        (
            {"bid_time_utc": 1001, "ask_time_utc": 1002, "received_utc": 1011},
            "NOT_YET_RECEIVED",
        ),
        ({"bid_time_utc": 980}, "STALE_QUOTE_SIDE"),
        ({"ask_time_utc": 991}, "SKEW_EXCEEDED"),
    ],
)
def test_ineligible_sample_cannot_prove_nbbo(changes, reason):
    result = compare(reference(**changes))
    assert result.status == "unverified" and result.reason == reason
    assert result.matching_prices is None and result.matching_sizes is None


@pytest.mark.parametrize(
    "changes",
    [
        {"ask_size": 0},
        {"bid": Decimal("2.50")},
        {"bid_time_utc": 1020},
        {"symbol": "O:SPX261228C07320000"},
        {"symbol": "O:SPXW261399C07320000"},
        {"source": "   "},
    ],
)
def test_am_root_crossed_or_incomplete_quotes_refused(changes):
    with pytest.raises(ValueError):
        reference(**changes)

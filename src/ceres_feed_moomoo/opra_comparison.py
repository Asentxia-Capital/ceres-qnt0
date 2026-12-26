"""Pure, price-redacted SPXW comparison for two already authorized quote sources."""

import re
from datetime import date
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal, NanosecondTimestamp

SPXW_SYMBOL = re.compile(r"(?:US\.|O:)?SPXW([0-9]{6})([CP])([0-9]{1,8})\Z")


def spxw_contract_key(symbol: str) -> str:
    """Join the same expiry, right and strike in Moomoo and padded OSI symbols."""
    match = SPXW_SYMBOL.fullmatch(symbol)
    if match is None or int(match[3]) == 0:
        raise ValueError("expected an SPXW contract symbol")
    expiry, right, mills = match.groups()
    date(2000 + int(expiry[:2]), int(expiry[2:4]), int(expiry[4:]))
    return f"SPXW{expiry}{right}{int(mills):08d}"


class ComparisonQuote(CeresBaseModel):
    """In-memory only. The caller establishes source identity and delivery rights."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    source: str = Field(min_length=1)
    quote_kind: Literal["provider-book", "opra-nbbo"]
    symbol: str
    bid: ExactDecimal = Field(gt=0, repr=False)
    ask: ExactDecimal = Field(gt=0, repr=False)
    bid_size: int = Field(strict=True, gt=0, repr=False)
    ask_size: int = Field(strict=True, gt=0, repr=False)
    bid_time_utc: NanosecondTimestamp
    ask_time_utc: NanosecondTimestamp
    received_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_quote(self) -> "ComparisonQuote":
        spxw_contract_key(self.symbol)
        if not self.source.strip():
            raise ValueError("quote source required")
        if self.bid > self.ask:
            raise ValueError("crossed quote")
        if max(self.bid_time_utc, self.ask_time_utc) > self.received_utc:
            raise ValueError("quote time follows receipt")
        return self


class QuoteComparison(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: Literal["match", "mismatch", "unverified"]
    reason: str | None = None
    max_side_skew_ns: int | None = None
    matching_prices: bool | None = None
    matching_sizes: bool | None = None


def compare_spxw_quotes(
    book: ComparisonQuote,
    reference: ComparisonQuote,
    *,
    as_of_utc: int,
    max_quote_age_ns: int,
    max_side_skew_ns: int,
) -> QuoteComparison:
    """Report sameness for one eligible sample without exposing quote values."""
    if (
        type(as_of_utc) is not int
        or not 0 <= as_of_utc < 2**63
        or type(max_quote_age_ns) is not int
        or max_quote_age_ns <= 0
        or type(max_side_skew_ns) is not int
        or max_side_skew_ns < 0
    ):
        raise ValueError(
            "a valid as-of clock and explicit comparison bounds are required"
        )
    if (
        book.quote_kind != "provider-book"
        or reference.quote_kind != "opra-nbbo"
        or book.source.strip().casefold() == reference.source.strip().casefold()
    ):
        return QuoteComparison(status="unverified", reason="INDEPENDENT_OPRA_REQUIRED")
    if spxw_contract_key(book.symbol) != spxw_contract_key(reference.symbol):
        return QuoteComparison(status="unverified", reason="CONTRACT_MISMATCH")
    if max(book.received_utc, reference.received_utc) > as_of_utc:
        return QuoteComparison(status="unverified", reason="NOT_YET_RECEIVED")
    oldest = min(
        book.bid_time_utc,
        book.ask_time_utc,
        reference.bid_time_utc,
        reference.ask_time_utc,
    )
    if as_of_utc - oldest > max_quote_age_ns:
        return QuoteComparison(status="unverified", reason="STALE_QUOTE_SIDE")
    skew = max(
        abs(book.bid_time_utc - reference.bid_time_utc),
        abs(book.ask_time_utc - reference.ask_time_utc),
    )
    if skew > max_side_skew_ns:
        return QuoteComparison(
            status="unverified", reason="SKEW_EXCEEDED", max_side_skew_ns=skew
        )
    prices = (book.bid, book.ask) == (reference.bid, reference.ask)
    sizes = (book.bid_size, book.ask_size) == (reference.bid_size, reference.ask_size)
    return QuoteComparison(
        status="match" if prices and sizes else "mismatch",
        max_side_skew_ns=skew,
        matching_prices=prices,
        matching_sizes=sizes,
    )

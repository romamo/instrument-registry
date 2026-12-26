"""A GBP query finds the London line quoted in pence, and an unconfirmed ticker is no match."""

import datetime
from dataclasses import dataclass, field
from unittest.mock import patch

import pytest
from pydantic_market_data.models import Price, Security, SecurityQuery

from instrument_registry.finder import resolve_and_persist, resolve_security, search_isin
from instrument_registry.models import AssetClass, Instrument, InstrumentType
from instrument_registry.quotes import in_minor_unit
from instrument_registry.registry import InstrumentRegistry

VOD = "GB00BH4HKS39"
DAY = datetime.date(2026, 12, 22)


@dataclass
class FakeOpenFigi:
    """Answers any currency with the exchange-less ticker, as OpenFIGI does"""

    def resolve_candidates(self, criteria):
        found = Security(symbol="VOD", name="VODAFONE GROUP PLC", currency=criteria.currency)
        return [found], None


@dataclass
class FakeProvider:
    """One listing, quoted in ``currency`` at ``price``"""

    symbol: str = "VOD.L"
    currency: str = "GBX"
    price: float = 127.05
    asked: list[str | None] = field(default_factory=list)

    def resolve(self, criteria):
        self.asked.append(str(criteria.currency) if criteria.currency else None)
        if criteria.currency and str(criteria.currency) != self.currency:
            return None
        return Security(symbol=self.symbol, name="Vodafone", currency=self.currency)

    def validate(self, symbol, date, price):
        return price.root == pytest.approx(self.price)

    def get_price(self, symbol, date=None):
        return Price(self.price)


@pytest.fixture(params=["openfigi", "no openfigi"])
def openfigi(request):
    source = FakeOpenFigi if request.param == "openfigi" else None
    with patch("instrument_registry.finder.OpenFIGIDataSource", source):
        yield source


def providers(provider):
    return (
        patch("instrument_registry.finder.YFinanceDataSource", lambda: provider),
        patch("instrument_registry.finder.FTDataSource", None),
    )


def query(currency, price=None):
    price_on = [{"price": price, "date": DAY}] if price is not None else None
    return SecurityQuery(isin=VOD, currency=currency, price_on=price_on)


def test_gbp_query_finds_the_pence_line(openfigi):
    yahoo, ft = providers(FakeProvider())
    with yahoo, ft:
        res = resolve_security(query("GBP"), include_price=True)
    assert res is not None
    assert (str(res.symbol), str(res.currency), res.price.root) == ("VOD.L", "GBX", 127.05)


def test_a_line_quoted_in_pounds_wins(openfigi):
    provider = FakeProvider(symbol="VUSA.L", currency="GBP", price=95.0)
    yahoo, ft = providers(provider)
    with yahoo, ft:
        (res,) = search_isin(query("GBP"))
    assert str(res.currency) == "GBP"
    assert "GBX" not in provider.asked


@pytest.mark.parametrize(("pounds", "found"), [(1.2705, True), (127.05, False)])
def test_price_in_pounds_is_checked_in_pence(pounds, found):
    yahoo, ft = providers(FakeProvider())
    with yahoo, ft, patch("instrument_registry.finder.OpenFIGIDataSource", FakeOpenFigi):
        assert bool(search_isin(query("GBP", pounds))) is found


@pytest.mark.parametrize("currency", ["USD", "GBP"])
def test_unconfirmed_openfigi_ticker_is_no_match(currency):
    yahoo, ft = providers(FakeProvider(currency="EUR"))
    with yahoo, ft, patch("instrument_registry.finder.OpenFIGIDataSource", FakeOpenFigi):
        assert search_isin(query(currency)) == []


def test_saved_in_pence_and_found_again_by_gbp(tmp_path, openfigi):
    registry = InstrumentRegistry(include_bundled=False)
    provider = FakeProvider()
    yahoo, ft = providers(provider)
    with yahoo, ft:
        first = resolve_and_persist(query("GBP", 1.2705), registry=registry, target_path=tmp_path)
        assert first is not None
        saved = first[1]
        assert saved is not None
        assert str(saved.currency) == "GBX"
        assert saved.validation_points is not None
        assert saved.validation_points[0].price.root == 127.05

        provider.asked.clear()
        again = resolve_and_persist(query("GBP"), registry=registry, target_path=tmp_path)
    assert again is not None
    assert again[1] is None
    assert str(again[0].currency) == "GBX"
    assert provider.asked == []


@dataclass
class SymbolGuesser(FakeProvider):
    """Knows no ISIN and answers a symbol search with another security, as Yahoo and FT do"""

    def resolve(self, criteria):
        if criteria.symbol is None:
            return None
        return Security(symbol="BPGG:LSE:GBP", name="Leveraged BP", currency="GBP")


@pytest.mark.parametrize(("price", "found"), [(None, False), (9.73, True)])
def test_symbol_guess_for_an_isin_needs_a_matching_price(price, found):
    criteria = query("GBP", price).model_copy(update={"symbol": "BP"})
    yahoo, ft = providers(SymbolGuesser())
    with yahoo, ft, patch("instrument_registry.finder.OpenFIGIDataSource", None):
        assert bool(search_isin(criteria)) is found


def test_three_letter_ticker_with_an_isin_is_not_a_currency_pair(openfigi):
    criteria = query("GBP").model_copy(update={"symbol": "VOD"})
    yahoo, ft = providers(FakeProvider())
    with yahoo, ft:
        res = resolve_security(criteria)
    assert res is not None
    assert (str(res.symbol), str(res.currency)) == ("VOD.L", "GBX")


def instrument(currency):
    return Instrument(
        symbol=f"VOD-{currency}",
        isin=VOD,
        currency=currency,
        instrument_type=InstrumentType.STOCK,
        asset_class=AssetClass.STOCK,
    )


@pytest.mark.parametrize(
    ("saved", "asked", "found"),
    [
        (["GBX"], "GBP", ["VOD-GBX"]),
        (["GBX", "GBP"], "GBP", ["VOD-GBP"]),
        (["GBP"], "GBX", []),
        (["USD"], "GBP", []),
    ],
)
def test_registry_prefers_the_asked_currency(saved, asked, found):
    registry = InstrumentRegistry(include_bundled=False)
    registry._instruments = [instrument(c) for c in saved]
    registry._rebuild_indices()
    assert [c.symbol for c in registry.find_candidates(query(asked))] == found


@pytest.mark.parametrize(
    ("currency", "minor"), [("GBP", "GBX"), ("ZAR", "ZAC"), ("ILS", "ILA"), ("USD", None)]
)
def test_minor_unit_criteria(currency, minor):
    result = in_minor_unit(query(currency, 1.2705))
    if minor is None:
        assert result is None
    else:
        assert str(result.currency) == minor
        assert result.price_on[0].price.root == 127.05

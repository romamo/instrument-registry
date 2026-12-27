"""A FIGI is resolved to the listing it names, by OpenFIGI's exchange, or to nothing."""

import datetime
from dataclasses import dataclass, field
from unittest.mock import patch

import pytest
from pydantic_market_data.models import Security, SecurityQuery

from instrument_registry.exchanges import is_listing, listing_tickers
from instrument_registry.finder import resolve_security, search_isin
from instrument_registry.interfaces import ProviderName

FIGI = "BBG000C6K6G9"
DAY = datetime.date(2026, 12, 22)


@dataclass
class FakeOpenFigi:
    """Vodafone's FIGI, listed on ``exchange``"""

    exchange: str | None = "LN"

    def resolve_candidates(self, criteria):
        found = Security(symbol="VOD", name="VODAFONE", exchange=self.exchange, figi=FIGI)
        return [found], 1


@dataclass
class FakeProvider:
    """Quotes ``listings`` (ticker → currency, price); answers an unknown one with ``guess``"""

    listings: dict[str, tuple[str, float]]
    guess: str | None = None
    asked: list[str] = field(default_factory=list)

    def resolve(self, criteria):
        assert criteria.figi is None
        if criteria.symbol is None:
            return None
        symbol = str(criteria.symbol)
        self.asked.append(symbol)
        if symbol not in self.listings:
            if self.guess is None:
                return None
            symbol = self.guess
        currency, _ = self.listings[symbol]
        if criteria.currency and str(criteria.currency) != currency:
            return None
        return Security(symbol=symbol, name=symbol, currency=currency)

    def validate(self, symbol, date, price):
        return price.root == pytest.approx(self.listings[str(symbol)][1])


LONDON = ("GBX", 127.05)
RECEIPT = ("USD", 16.35)


def providers(yahoo=None, ft=None, exchange="LN", openfigi=True):
    return (
        patch("instrument_registry.finder.YFinanceDataSource", yahoo and (lambda: yahoo)),
        patch("instrument_registry.finder.FTDataSource", ft and (lambda: ft)),
        patch(
            "instrument_registry.finder.OpenFIGIDataSource",
            (lambda: FakeOpenFigi(exchange)) if openfigi else None,
        ),
    )


def query(currency=None, price=None, symbol=None):
    price_on = [{"price": price, "date": DAY}] if price is not None else None
    return SecurityQuery(figi=FIGI, symbol=symbol, currency=currency, price_on=price_on)


@pytest.mark.parametrize("currency", [None, "GBP", "GBX"])
def test_london_figi_is_not_the_us_receipt(currency):
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT, "VOD.L": LONDON}))
    with yahoo, ft, figi:
        res = resolve_security(query(currency))
    assert res is not None
    assert (str(res.symbol), str(res.currency)) == ("VOD.L", "GBX")
    assert res.metadata is None


def test_ft_answers_when_yahoo_does_not():
    source = FakeProvider({"VOD:LSE": LONDON})
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT}), source)
    with yahoo, ft, figi:
        (res,) = search_isin(query("GBP"))
    assert (res.provider, str(res.symbol)) == (ProviderName.FT, "VOD:LSE")


def test_a_similar_ticker_is_no_match():
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT}, guess="VOD"))
    with yahoo, ft, figi:
        assert search_isin(query()) == []


@pytest.mark.parametrize("exchange", [None, "XX"])
@pytest.mark.parametrize(("price", "found"), [(None, False), (127.05, False), (16.35, True)])
def test_unknown_exchange_needs_a_matching_price(exchange, price, found):
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT}), exchange=exchange)
    with yahoo, ft, figi:
        assert bool(search_isin(query("USD", price))) is found


@pytest.mark.parametrize(("pounds", "found"), [(1.2705, True), (127.05, False)])
def test_price_is_checked_on_the_listing(pounds, found):
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT, "VOD.L": LONDON}))
    with yahoo, ft, figi:
        assert bool(search_isin(query("GBP", pounds))) is found


def test_without_openfigi_the_symbol_alone_is_no_match():
    yahoo, ft, figi = providers(FakeProvider({"VOD": RECEIPT}), openfigi=False)
    with yahoo, ft, figi:
        assert search_isin(query(symbol="VOD")) == []


@pytest.mark.parametrize(
    ("ticker", "exchange", "yahoo", "ft"),
    [
        ("BP/", "LN", "BP.L", "BP:LSE"),
        ("BRK/B", "US", "BRK-B", "BRK.B:NSQ"),
        ("SAP", "GY", "SAP.DE", "SAP:GER"),
        ("5", "HK", "0005.HK", "5:HKG"),
    ],
)
def test_listing_tickers(ticker, exchange, yahoo, ft):
    assert listing_tickers(ticker, exchange, ProviderName.YAHOO) == (yahoo,)
    assert listing_tickers(ticker, exchange, ProviderName.FT)[0] == ft


def test_ft_fund_listing_carries_its_currency():
    assert is_listing("4GLD:GER:EUR", "4GLD:GER", ProviderName.FT)
    assert not is_listing("4GLDX:GER", "4GLD:GER", ProviderName.FT)

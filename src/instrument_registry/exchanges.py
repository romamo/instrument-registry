"""The ticker each price provider gives a listing that OpenFIGI names by ticker and exchange."""

from __future__ import annotations

from dataclasses import dataclass

from .interfaces import ProviderName


@dataclass(frozen=True)
class Exchange:
    """How Yahoo and FT mark a listing on one exchange"""

    yahoo_suffix: str
    ft_codes: tuple[str, ...]


_US = Exchange("", ("NSQ", "NYQ", "PCQ", "ASQ", "BTQ"))
_XETRA = Exchange(".DE", ("GER",))
_SWISS = Exchange(".SW", ("SWX",))
_MADRID = Exchange(".MC", ("MCE",))
_TOKYO = Exchange(".T", ("TYO",))
_SYDNEY = Exchange(".AX", ("ASX",))
_TORONTO = Exchange(".TO", ("TOR",))

# By OpenFIGI's exchCode. A country's composite code (US, GR, SW, SM, JP, AU, CN) stands for its
# main exchange. An exchange missing here leaves the ticker unconfirmed, never guessed.
EXCHANGES: dict[str, Exchange] = {
    "US": _US,
    "UN": _US,
    "UQ": _US,
    "UR": _US,
    "UW": _US,
    "UA": _US,
    "UP": _US,
    "UF": _US,
    "LN": Exchange(".L", ("LSE",)),
    "GR": _XETRA,
    "GY": _XETRA,
    "GF": Exchange(".F", ("FRA",)),
    "FP": Exchange(".PA", ("PAR",)),
    "NA": Exchange(".AS", ("AEX",)),
    "BB": Exchange(".BR", ("BRU",)),
    "PL": Exchange(".LS", ("LIS",)),
    "IM": Exchange(".MI", ("MIL",)),
    "SM": _MADRID,
    "SQ": _MADRID,
    "SW": _SWISS,
    "SE": _SWISS,
    "AV": Exchange(".VI", ("VIE",)),
    "SS": Exchange(".ST", ("STO",)),
    "DC": Exchange(".CO", ("CPH",)),
    "NO": Exchange(".OL", ("OSL",)),
    "FH": Exchange(".HE", ("HEX",)),
    "PW": Exchange(".WA", ("WSE",)),
    "JP": _TOKYO,
    "JT": _TOKYO,
    "AU": _SYDNEY,
    "AT": _SYDNEY,
    "CN": _TORONTO,
    "CT": _TORONTO,
    "HK": Exchange(".HK", ("HKG",)),
    "SP": Exchange(".SI", ("SES",)),
    "SJ": Exchange(".JO", ("JNB",)),
}


def listing_tickers(ticker: str, exchange: str | None, provider: ProviderName) -> tuple[str, ...]:
    """The tickers ``provider`` can give OpenFIGI's ``ticker`` on ``exchange``; none if unknown.

    OpenFIGI pads a short London ticker with a slash (``BP/``) and puts one before a share
    class (``BRK/B``), which Yahoo spells ``BRK-B`` and FT ``BRK.B``.
    """
    venue = EXCHANGES.get(exchange or "")
    if venue is None:
        return ()
    base = ticker.rstrip("/")
    if provider is ProviderName.YAHOO:
        # Yahoo pads Hong Kong's numbers to four digits
        local = base.zfill(4) if venue.yahoo_suffix == ".HK" else base.replace("/", "-")
        return (f"{local}{venue.yahoo_suffix}",)
    if provider is ProviderName.FT:
        return tuple(f"{base.replace('/', '.')}:{code}" for code in venue.ft_codes)
    return ()


def is_listing(symbol: str, ticker: str, provider: ProviderName) -> bool:
    """Whether a provider's answer ``symbol`` is the listing ``ticker`` and not a similar one"""
    if provider is ProviderName.FT:
        # FT adds the currency of a fund: 4GLD:GER:EUR
        return symbol == ticker or symbol.startswith(f"{ticker}:")
    return symbol == ticker

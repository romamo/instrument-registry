"""Minor-unit quotes: a security traded in pounds is usually quoted in pence."""

from decimal import Decimal

from pydantic_market_data.models import (
    CurrencyCode,
    Price,
    PriceOnDate,
    QuoteCurrency,
    SecurityQuery,
)

# Major currency -> its minor-unit quote code, e.g. GBP -> GBX
_MINOR_OF: dict[str, CurrencyCode] = {
    str(code.to_major().currency): code
    for code in (CurrencyCode(QuoteCurrency(raw)) for raw in QuoteCurrency.allowed_codes)
    if code.to_major().factor != 1
}


def minor_unit(currency: CurrencyCode.Input) -> CurrencyCode | None:
    """The minor-unit code ``currency`` is also quoted in, or None when it has none"""
    return _MINOR_OF.get(str(currency).upper())


def to_minor(price_on: PriceOnDate, minor: CurrencyCode) -> PriceOnDate:
    """The same price in minor units: 1.27 pounds is 127 pence"""
    major_price = price_on.price.root if isinstance(price_on.price, Price) else price_on.price
    minor_price = Decimal(str(major_price)) * minor.to_major().factor
    return price_on.model_copy(update={"price": Price(float(minor_price))})


def in_minor_unit(criteria: SecurityQuery) -> SecurityQuery | None:
    """The same query for the minor-unit line, its prices converted; None when there is none"""
    minor = minor_unit(criteria.currency) if criteria.currency else None
    if minor is None:
        return None
    price_on = [to_minor(p, minor) for p in criteria.price_on] if criteria.price_on else None
    return criteria.model_copy(update={"currency": minor, "price_on": price_on})

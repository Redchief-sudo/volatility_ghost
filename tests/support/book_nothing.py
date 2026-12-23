"""Stand-in for ``OrderManager.book_venue_fills`` in tests whose venue record holds no trade."""


async def book_nothing(fills, repeated):
    assert not list(fills) and not repeated, "this stand-in is only for a record without trades"
    return 0

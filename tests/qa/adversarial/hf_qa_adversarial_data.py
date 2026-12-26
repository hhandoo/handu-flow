"""Synthetic adversarial datasets of the QA area ``adversarial`` (no real data).

``ADV_SCHEMA`` covers every value class of the area: NULLs everywhere except the key,
empty and whitespace-only strings, multilingual Unicode (CJK, Arabic RTL, combining
characters, NFC and NFD forms of the same text), emoji with ZWJ sequences, 1 MiB strings,
DECIMAL(38,18) and DECIMAL(38,0) boundaries, BIGINT/INT/SMALLINT/TINYINT limits, negative
values, DOUBLE NaN, +/-Infinity, -0.0 and 0.0, FLOAT, TIMESTAMP and TIMESTAMP_NTZ at
0001-01-01 and 9999-12-31 with microseconds, DATE limits, arrays with NULL elements, maps
with NULL values, nested structs, BINARY (all 256 byte values).
"""

from __future__ import annotations

import datetime as dt
import unicodedata
from decimal import Decimal
from typing import Any

from pyspark.sql import Row

UTC = dt.UTC

ADV_SCHEMA = (
    "id BIGINT, txt STRING, txt2 STRING, i INT, big BIGINT, sm SMALLINT, ti TINYINT, "
    "d DOUBLE, f FLOAT, dec18 DECIMAL(38,18), dec0 DECIMAL(38,0), flag BOOLEAN, "
    "ts TIMESTAMP, ntz TIMESTAMP_NTZ, dt DATE, bin BINARY, arr ARRAY<STRING>, "
    "mp MAP<STRING, INT>, "
    "st STRUCT<a: INT, b: STRUCT<c: STRING, d: ARRAY<INT>>, e: DECIMAL(38,18), f: BINARY>"
)
ADV_COLUMNS = [
    "id",
    "txt",
    "txt2",
    "i",
    "big",
    "sm",
    "ti",
    "d",
    "f",
    "dec18",
    "dec0",
    "flag",
    "ts",
    "ntz",
    "dt",
    "bin",
    "arr",
    "mp",
    "st",
]

MIB = 1 << 20
DEC18_MAX = Decimal("99999999999999999999.999999999999999999")
DEC18_MIN = Decimal("-99999999999999999999.999999999999999999")
#: DEC18_MAX minus 1E-18 (written out: Python's default decimal context rounds to 28 digits)
DEC18_MAX_MINUS_TINY = Decimal("99999999999999999999.999999999999999998")
DEC18_TINY = Decimal("0.000000000000000001")
DEC18_MINUS_TINY = Decimal("-0.000000000000000001")
DEC0_MAX = Decimal("9" * 38)
DEC0_MIN = Decimal("-" + "9" * 38)
BIGINT_MAX = 2**63 - 1
BIGINT_MIN = -(2**63)
INT_MAX = 2**31 - 1
INT_MIN = -(2**31)
TS_MIN = dt.datetime(1, 1, 1, 0, 0, 0, tzinfo=UTC)
TS_MAX = dt.datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
NTZ_MIN = dt.datetime(1, 1, 1, 0, 0, 0)
NTZ_MAX = dt.datetime(9999, 12, 31, 23, 59, 59, 999999)
DATE_MIN = dt.date(1, 1, 1)
DATE_MAX = dt.date(9999, 12, 31)

NFC_CAFE = unicodedata.normalize("NFC", "café crème")
NFD_CAFE = unicodedata.normalize("NFD", "café crème")
assert NFC_CAFE != NFD_CAFE
CJK = "漢字かなカナ한국어中文𠜎𠜱"  # includes supplementary-plane CJK
ARABIC = "\u200fمرحبا بالعالم\u200e – שלום"  # RTL with directional marks
COMBINING = "Z\u0351\u0352a\u0353l\u0354g\u0355o\u0356"  # stacked combining marks
EMOJI = "👨\u200d👩\u200d👧\u200d👦 🏳️\u200d🌈 👍🏽 ❤️ 🇮🇳"  # ZWJ, VS16, skin tone, flag
JSON_HOSTILE = 'q"uote \\back\\slash /slash \b\f\n\r\t \x00\x01\x1f\x7f \u2028\u2029 </script>'
WHITESPACE = [" ", "   ", "\t", "\n", "\u00a0", "\u3000", "\u2003"]
LONG_ASCII = "x" * MIB
LONG_UNICODE = ("日本語😀" * (MIB // 16 + 1))[: MIB // 4]  # ~1 MiB in UTF-8
ALL_BYTES = bytes(range(256))


def st(
    a: int | None, c: str | None, d: list[int | None] | None, e: Decimal | None, f: bytes | None
) -> Row:
    return Row(a=a, b=None if c is None and d is None else Row(c=c, d=d), e=e, f=f)


def adv_row(
    id_: int,
    txt: str | None = None,
    txt2: str | None = None,
    i: int | None = None,
    big: int | None = None,
    sm: int | None = None,
    ti: int | None = None,
    d: float | None = None,
    f: float | None = None,
    dec18: Decimal | None = None,
    dec0: Decimal | None = None,
    flag: bool | None = None,
    ts: dt.datetime | None = None,
    ntz: dt.datetime | None = None,
    dt_: dt.date | None = None,
    bin_: bytes | None = None,
    arr: list[str | None] | None = None,
    mp: dict[str, int | None] | None = None,
    st_: Row | None = None,
) -> tuple[Any, ...]:
    return (
        id_,
        txt,
        txt2,
        i,
        big,
        sm,
        ti,
        d,
        f,
        dec18,
        dec0,
        flag,
        ts,
        ntz,
        dt_,
        bin_,
        arr,
        mp,
        st_,
    )


def initial_rows(long_strings: bool = True) -> list[tuple[Any, ...]]:
    """Rows 1..14: one adversarial value class each (row 1: all NULL except the key)."""

    rows = [
        adv_row(1),
        adv_row(
            2,
            txt="",
            txt2="",
            i=0,
            big=0,
            sm=0,
            ti=0,
            d=0.0,
            f=0.0,
            dec18=Decimal("0E-18"),
            dec0=Decimal("0"),
            flag=False,
            bin_=b"",
            arr=[],
            mp={},
            st_=Row(a=None, b=None, e=None, f=None),
        ),
        adv_row(3, txt=" ", txt2="\t\n\u00a0\u3000", arr=WHITESPACE, mp={" ": 1, "": 2}),
        adv_row(4, txt=CJK, txt2=ARABIC, arr=[CJK, ARABIC, COMBINING], mp={CJK: 1, ARABIC: 2}),
        adv_row(5, txt=NFC_CAFE, txt2=COMBINING, mp={NFC_CAFE: 1}),
        adv_row(6, txt=NFD_CAFE, txt2=COMBINING, mp={NFD_CAFE: 1}),
        adv_row(7, txt=EMOJI, txt2=JSON_HOSTILE, arr=[EMOJI, None, JSON_HOSTILE], mp={EMOJI: None}),
        adv_row(
            8,
            dec18=DEC18_MAX,
            dec0=DEC0_MAX,
            big=BIGINT_MAX,
            i=INT_MAX,
            sm=32767,
            ti=127,
            st_=st(INT_MAX, "max", [INT_MAX, None], DEC18_MAX, b"\xff"),
        ),
        adv_row(
            9,
            dec18=DEC18_MIN,
            dec0=DEC0_MIN,
            big=BIGINT_MIN,
            i=INT_MIN,
            sm=-32768,
            ti=-128,
            st_=st(INT_MIN, "min", [INT_MIN], DEC18_MIN, b"\x00"),
        ),
        adv_row(10, d=float("nan"), f=float("nan"), dec18=DEC18_TINY, dec0=Decimal("-1")),
        adv_row(11, d=float("inf"), f=float("-inf"), big=-1, i=-1, flag=True),
        adv_row(12, d=-0.0, f=-0.0, dec18=DEC18_MINUS_TINY),
        adv_row(
            13,
            ts=TS_MIN,
            ntz=NTZ_MIN,
            dt_=DATE_MIN,
            d=1.7976931348623157e308,
            f=3.4028234663852886e38,
            bin_=ALL_BYTES,
        ),
        adv_row(
            14,
            ts=TS_MAX,
            ntz=NTZ_MAX,
            dt_=DATE_MAX,
            d=-2.2250738585072014e-308,
            f=1.1754943508222875e-38,
            arr=[None, None],
            st_=st(None, None, [None], None, None),
        ),
    ]
    if long_strings:
        rows.append(adv_row(15, txt=LONG_ASCII, txt2=LONG_UNICODE, arr=[LONG_ASCII[:1000]]))
    return rows


def counterpart_updates() -> list[tuple[Any, ...]]:
    """Updates of existing keys to a 'nearly identical' adversarial value.

    Each pair differs in a way a weak comparison could miss: NULL -> '', '' -> NULL,
    NFC -> NFD, 0.0 -> -0.0, -0.0 -> 0.0, NaN -> +Infinity, decimal max -> max minus
    1E-18, timestamp max -> max minus 1 microsecond, one map value NULL -> 0.
    """

    return [
        adv_row(1, txt="", txt2=" "),  # NULL -> '' and NULL -> ' '
        adv_row(2, txt=None, txt2=""),  # '' -> NULL (everything else NULL now)
        adv_row(5, txt=NFD_CAFE, txt2=COMBINING, mp={NFC_CAFE: 1}),  # NFC -> NFD text
        adv_row(12, d=0.0, f=-0.0, dec18=DEC18_MINUS_TINY),  # -0.0 -> 0.0 (DOUBLE only)
        adv_row(10, d=float("inf"), f=float("nan"), dec18=DEC18_TINY, dec0=Decimal("-1")),
        adv_row(
            8,
            dec18=DEC18_MAX_MINUS_TINY,
            dec0=DEC0_MAX,
            big=BIGINT_MAX,
            i=INT_MAX,
            sm=32767,
            ti=127,
            st_=st(INT_MAX, "max", [INT_MAX, None], DEC18_MAX, b"\xff"),
        ),
        adv_row(
            14,
            ts=TS_MAX - dt.timedelta(microseconds=1),
            ntz=NTZ_MAX,
            dt_=DATE_MAX,
            d=-2.2250738585072014e-308,
            f=1.1754943508222875e-38,
            arr=[None, None],
            st_=st(None, None, [None], None, None),
        ),
        adv_row(7, txt=EMOJI, txt2=JSON_HOSTILE, arr=[EMOJI, None, JSON_HOSTILE], mp={EMOJI: 0}),
        # unchanged values for key 4 (an upsert with the same hash must do nothing)
        adv_row(4, txt=CJK, txt2=ARABIC, arr=[CJK, ARABIC, COMBINING], mp={CJK: 1, ARABIC: 2}),
    ]


def new_rows() -> list[tuple[Any, ...]]:
    """New keys with adversarial values (inserted in the same MERGE as the updates)."""

    return [
        adv_row(100, txt="null", txt2="NaN", d=-0.0, i=-0, arr=["", " ", None]),
        adv_row(101, txt="1", txt2="0", d=0.0, f=0.0, mp={"null": None}),
        adv_row(102, txt=NFD_CAFE, txt2=NFC_CAFE, ts=TS_MIN, ntz=NTZ_MAX, dt_=DATE_MIN),
    ]


#: Keys the second source commit deletes.
DELETED_KEYS = (3, 11)

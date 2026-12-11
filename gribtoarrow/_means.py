"""
The ecCodes parameters of time means of instantaneous variables (#23): ``averaged("2t")`` over a window is
``avg_2t`` (228004, "Time-mean 2 metre temperature"), in the same units.

Each entry was checked against the ecCodes bundled with gribtoarrow (2.41): the target's name is "Time-mean" (or
"Mean") followed by the source's, its units are the source's and its ``stepType`` is ``avg``
(``tests/test_rates.py``). A variable not listed keeps its own name (its ``stepType`` is ``avg``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Mean:
    source: int  # paramId of the instantaneous variable
    short_name: str  # of its time mean
    param_id: int


#: source paramId -> its time mean
MEANS: dict[int, Mean] = {
    m.source: m
    for m in (
        Mean(167, "avg_2t", 228004),
        Mean(168, "avg_2d", 235168),
        Mean(165, "avg_10u", 235165),
        Mean(166, "avg_10v", 235166),
        Mean(207, "avg_10ws", 228005),
        Mean(151, "avg_msl", 235151),
        Mean(134, "avg_sp", 235134),
        Mean(235, "avg_skt", 235079),
        Mean(164, "meantcc", 228006),
        Mean(129, "avg_z", 235129),
        Mean(130, "avg_t", 235130),
        Mean(131, "avg_u", 235131),
        Mean(132, "avg_v", 235132),
        Mean(133, "avg_q", 235133),
        Mean(135, "avg_w", 235135),
        Mean(138, "avg_vo", 235138),
        Mean(155, "avg_d", 235155),
        Mean(157, "avg_r", 235157),
        Mean(159, "avg_blh", 235159),
        Mean(136, "avg_tcw", 235136),
        Mean(34, "avg_sst", 235084),
        Mean(31, "avg_ci", 235083),
        Mean(141, "avg_sd_m", 235141),
    )
}


def of(param_id: Any) -> Mean | None:
    """The time mean of the instantaneous variable ``param_id``, or None."""
    try:
        return MEANS.get(int(param_id))
    except (TypeError, ValueError):
        return None


#: The max and min variables whose midrange ``(max + min) / 2`` is that of an instantaneous variable, by its name:
#: ECMWF ``mx2t`` / ``mn2t`` (since the previous post-processing), ``mx2t3``, ``mx2t6``, ``mx2t24`` and the NCEP
#: ``tmax`` / ``tmin`` (GFS, GEFS), all 2 m temperature. Names as the bundled ecCodes decodes them.
EXTREMES: dict[str, tuple[tuple[str, str], ...]] = {
    "2t": (("mx2t", "mn2t"), ("mx2t3", "mn2t3"), ("mx2t6", "mn2t6"), ("mx2t24", "mn2t24"), ("tmax", "tmin")),
}

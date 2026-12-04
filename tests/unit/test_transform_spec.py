from datetime import timedelta

import pandas as pd
import pytest

import acquirium as aq
from acquirium.transform_spec import duration_ns


@pytest.mark.parametrize("text, expected", [
    ("5m", 300 * 10**9),
    ("1h30m", 5400 * 10**9),
    ("1d2h3m4s5ms6us", 93_784_005_006_000),
    ("250ms", 250 * 10**6),
    ("0s", 0),
])
def test_duration_strings_name_each_unit_once_largest_first(text, expected):
    assert duration_ns(text, "width") == expected


@pytest.mark.parametrize("text", ["5", "1m1h", "1h1h", "5 m", "1.5h", "-5m", "5M", "1mo", ""])
def test_other_duration_strings_are_rejected(text):
    with pytest.raises(ValueError, match="width must be a duration"):
        duration_ns(text, "width")


def test_windows_accept_duration_strings_and_timedeltas_alike():
    assert aq.FixedBucket("1h").to_dict() == aq.FixedBucket(timedelta(hours=1)).to_dict()
    assert (aq.Rolling(lookback="2h", step="1m", lookahead="2h").to_dict()
            == aq.Rolling(lookback=pd.Timedelta("2h"), step=pd.Timedelta("1m"),
                          lookahead=pd.Timedelta("2h")).to_dict())
    assert aq.Rolling(lookback="2h", step="1m").to_dict()["lookahead_ns"] == 0
    with pytest.raises(TypeError, match="width must be a duration"):
        aq.FixedBucket(3600)

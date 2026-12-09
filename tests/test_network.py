"""Real downloads from NOAA GFS on AWS open data. Skipped unless run with ``-m network`` (or GRIBTOARROW_NETWORK=1)."""

import datetime
import urllib.error
import urllib.request

import pytest

from gribtoarrow import GribReader, deaccumulated

pytestmark = pytest.mark.network

GFS = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{day}/00/atmos/gfs.t00z.pgrb2.0p25.f000"


def latest_gfs_url() -> str:
    today = datetime.datetime.now(datetime.timezone.utc).date()
    for back in range(1, 8):
        url = GFS.format(day=(today - datetime.timedelta(days=back)).strftime("%Y%m%d"))
        try:
            urllib.request.urlopen(urllib.request.Request(url + ".idx", method="HEAD"), timeout=30).close()
            return url
        except urllib.error.URLError:
            continue
    pytest.skip("no recent GFS run found")


def test_gfs_2m_temperature_from_idx():
    url = latest_gfs_url()
    messages = list(GribReader.from_url(url, where=r":TMP:2 m above ground:"))
    assert len(messages) == 1
    message = messages[0]
    assert message.get_short_name() == "2t"
    data = message.get_data()
    assert data.num_rows == 721 * 1440
    assert 150 < data.column("Values")[0].as_py() < 350  # Kelvin


def test_gfs_hourly_precipitation_from_the_previous_steps_file():
    # f012 holds the 6-12 bucket of APCP. GFS 0.25 is hourly to 120 h, so f011 has 6-11 and the finest window is
    # 11-12; 3 hour windows sum 9-10, 10-11 and 11-12, found through the .idx of f009 .. f011
    url = latest_gfs_url().replace(".f000", ".f012")
    pattern = url.replace(".f012", ".f{step:03d}")
    hourly = GribReader.from_url(url, where={"variable": "APCP", "forecast": "6-12 hour acc fcst"})
    assert [(f.start_step, f.step) for f in hourly.with_derived(deaccumulated("tp"), original="drop", search=pattern)] == [
        (11, 12)
    ]
    reader = GribReader.from_url(url, where={"variable": "APCP", "forecast": "6-12 hour acc fcst"})
    fields = list(reader.with_derived(deaccumulated("tp", interval=3), original="drop", search=pattern))
    assert [(f.start_step, f.step) for f in fields] == [(9, 12)]
    values = fields[0].get_data()["Values"]
    assert values.null_count == 0
    assert 0.0 <= min(values.to_pylist()) and max(values.to_pylist()) < 500  # kg m**-2 in 3 hours

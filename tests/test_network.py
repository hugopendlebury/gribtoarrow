"""Real downloads from NOAA GFS on AWS open data. Skipped unless run with ``-m network`` (or GRIBTOARROW_NETWORK=1)."""

import datetime
import urllib.error
import urllib.request

import pytest

from gribtoarrow import GribReader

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

import datetime
import gc
import os
import subprocess
import sys
import textwrap

import pytest


class TestLifetimes:
    def test_messages_outlive_iteration(self, resource):
        from gribtoarrow import GribReader

        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003")
        msgs = list(reader)
        assert len(msgs) == 85
        assert [m.getGribMessageId() for m in msgs] == list(range(85))

        # Every message must still be valid once iteration has finished
        for m in msgs:
            assert m.getParameterId() >= 0
            assert m.getData().num_rows == 259920

    def test_messages_keep_reader_alive(self, resource):
        from gribtoarrow import GribReader

        msgs = list(GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"))
        gc.collect()
        assert msgs[-1].getShortName()
        assert msgs[0].getGribMessageId() == 0

    def test_break_then_new_reader(self, resource):
        from gribtoarrow import GribReader

        path = str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"
        reader = GribReader(path)
        for message in reader:
            assert message.getGribMessageId() == 0
            break

        # A fresh reader is unaffected by the abandoned one
        assert sum(1 for _ in GribReader(path)) == 85
        del reader
        gc.collect()

    def test_chained_reader_stays_alive(self, resource):
        from gribtoarrow import GribReader

        reader = GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003").withEnabledStationFiltering(False)
        gc.collect()
        assert sum(1 for _ in reader) == 85

    def test_get_data_with_locations_without_locations_raises(self, resource):
        import gribtoarrow

        reader = gribtoarrow.GribReader(str(resource) + "/gep01.t00z.pgrb2a.0p50.f003")
        message = next(iter(reader))
        with pytest.raises(gribtoarrow.GribException, match="withLocations"):
            message.getDataWithLocations()

    def test_chrono_date_is_utc_regardless_of_tz(self, resource):
        from gribtoarrow import GribReader

        message = next(iter(GribReader(str(resource) + "/ecmwfaifs6h.grib")))
        # date / time keys are 20240317 / 1800 and the step is 6 hours
        assert message.getChronoDate() == datetime.datetime(2024, 3, 17, 18, 0)
        assert message.getObsDate() == datetime.datetime(2024, 3, 18, 0, 0)

    @pytest.mark.skipif(not hasattr(os, "environ") or sys.platform == "win32", reason="needs time.tzset")
    @pytest.mark.parametrize("tz", ["UTC", "America/New_York", "Asia/Kolkata"])
    def test_chrono_date_independent_of_tz_subprocess(self, resource, tz, tmp_path):
        script = textwrap.dedent(
            f"""
            import os, time
            os.environ["TZ"] = {tz!r}
            time.tzset()
            from gribtoarrow import GribReader
            m = next(iter(GribReader({str(resource) + "/gep01.t00z.pgrb2a.0p50.f003"!r})))
            print(m.getChronoDate().isoformat(), m.getObsDate().isoformat())
            """
        )
        env = dict(os.environ)
        env["TZ"] = tz
        out = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, env=env, check=True,
                             cwd=tmp_path)
        assert out.stdout.strip() == "2023-12-08T00:00:00 2023-12-08T03:00:00"

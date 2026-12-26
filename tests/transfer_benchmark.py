"""Explicit benchmark, excluded from ordinary test discovery."""
import asyncio
import tempfile
import tracemalloc
from pathlib import Path
from test_transfer_engine import Fixture, M, download, generate, sha256_file, upload


def test_transfer_comparison():
    async def compare(root):
        for size, ceiling, lane, ranges, uploads in [
            (97*M+9, 24e6, 12e6, [("single",32),("auto",32),("auto",8)], [(1,32),(2,32),(2,16),(2,8)]),
            (19*M+9, 6e6, 6e6, [("single",4),("auto",4)], [(1,8),(2,8)]),
        ]:
            digest = generate(root/"src",size)
            for direction, options in [("GET",ranges),("PUT",uploads)]:
                for mode, part in options:
                    fixture = Fixture(size,limit=ceiling,per_lane=lane,latency=.075)
                    tracemalloc.start()
                    try:
                        if direction == "GET":
                            stats = await download(root,fixture,mode,part)
                            assert sha256_file(root/"out") == digest
                        else:
                            stats = await upload(root,fixture,mode,part)
                        peak = tracemalloc.get_traced_memory()[1]/M
                    finally:
                        tracemalloc.stop()
                    print(direction,mode,part,"MiB parts",round(size/M),"MiB total",
                          stats["average_MBps"],"MB/s",stats["elapsed_seconds"],"s",
                          stats["first_data_seconds"],"first",stats["retries"],"retries",
                          round(peak,2),"MiB Python peak, hash OK",flush=True)
                    assert peak < 16
    with tempfile.TemporaryDirectory(prefix="localtyde-bench-") as d:
        asyncio.run(compare(Path(d)))

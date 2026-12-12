"""GPU utilization CSV consumed by tools/plot_results.py."""
import csv
import json
from contextlib import contextmanager
import subprocess
import threading
import time


def sample():
    output = subprocess.check_output([
        "hy-smi", "--showuse", "--showmeminfo", "vram", "--json",
    ], text=True, timeout=5)
    row = {"timestamp": time.time()}
    for card, stats in json.loads(output).items():
        index = card.removeprefix('card')
        if index.isdigit():
            row[f"gpu{index}_util"] = float(stats['HCU use (%)'])
            row[f"gpu{index}_mem"] = int(stats['vram Total Used Memory (MiB)'])
    if len(row) == 1:
        raise RuntimeError('hy-smi returned no DCU counters')
    return row


@contextmanager
def monitor_gpu(path, interval=1):
    stop = threading.Event()
    failures = []
    with path.open("w", newline="") as stream:
        first = sample()
        writer = csv.DictWriter(stream, fieldnames=list(first))
        writer.writeheader()
        writer.writerow(first)

        def collect():
            while not stop.wait(interval):
                try:
                    writer.writerow(sample())
                    stream.flush()
                except Exception as exc:
                    failures.append(exc)
                    return

        thread = threading.Thread(target=collect, name="gpu-monitor", daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
    if failures:
        raise RuntimeError("GPU utilization sampling failed") from failures[0]

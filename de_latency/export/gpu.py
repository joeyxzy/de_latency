"""CUPTI/ROCTracer host and device tracks with one-to-one launch flows."""
from collections import defaultdict

from de_latency.analysis.clocks import to_int
from de_latency.analysis.correlation import cupti_corr_key, kernels_for_launch


def append_gpu_trace(events, writer, api_events, kernel_index, kernels, fallback_pid=None):
    api_events.sort(key=lambda item: item["start_ns"])
    lane_ends = defaultdict(list)
    kernel_flows = {}
    for api in api_events:
        dcu = api.get("backend") == "roctracer"
        if dcu and api.get("type") == "marker":
            # Already exported as de_marker:<role>|<key> on the DCU queue.
            continue
        start, end = api["start_ns"], api["end_ns"]
        pid = api.get("pid")
        if not pid and fallback_pid is not None:
            pid = fallback_pid
        tid = to_int(api.get("tid"))
        if tid is None or tid <= 0:
            lanes = lane_ends[pid]
            index = next((i for i, boundary in enumerate(lanes) if start >= boundary), None)
            if index is None:
                index = len(lanes)
                lanes.append(end)
                events.append({"name": "thread_name", "ph": "M", "pid": pid,
                               "tid": 10_000_000 + index,
                               "args": {"name": f"{'ROCTracer' if dcu else 'CUPTI'} API lane {index + 1} (tid unknown)"}})
            else:
                lanes[index] = end
            tid = 10_000_000 + index
        hsa = dcu and api.get('type') == 'driver'
        matched = [] if hsa else kernels_for_launch(kernel_index, api, pid)
        if dcu:
            for device in matched:
                for key in ('gridX', 'gridY', 'gridZ', 'blockX', 'blockY', 'blockZ',
                            'dynamicSharedMemory', 'bytes', 'value'):
                    if key in api:
                        device[key] = api[key]
        names = [kernel.get("name", "unknown") for kernel in matched]
        source_pid, correlation = cupti_corr_key(api, pid_override=pid)
        name = api.get("name", "cuda_runtime")
        category = 'hsa_api' if hsa else 'hip_runtime' if dcu else 'cuda_runtime'
        events.append(writer.event(name=name, cat=category, ph="X", ts=start,
            dur=end - start, pid=pid, tid=tid,
            args={"correlationId": api.get("correlationId"),
                  "correlationKey": f"{source_pid}:{correlation}",
                  "kernels": "\n".join(names[:5]) + ("..." if len(names) > 5 else ""),
                  "is_graph": "graph" in name.lower()}))
        for kernel in matched:
            if kernel.get("start_ns", 0) <= 0 or id(kernel) in kernel_flows:
                continue
            flow = 1_000_000_000 + len(kernel_flows)
            kernel_flows[id(kernel)] = flow
            events.append(writer.flow("s", start, pid, tid, flow))
    tracks, streams = {}, set()
    for kernel in kernels:
        start, end = kernel["start_ns"], kernel["end_ns"]
        key = (to_int(kernel.get("pid")) or 0, to_int(kernel.get("deviceId")) or 0)
        if key not in tracks:
            tracks[key] = 9000 + len(tracks)
            label = 'DCU' if kernel.get('backend') == 'roctracer' else 'GPU local'
            events.append({"name": "process_name", "ph": "M", "pid": tracks[key],
                           "args": {"name": f"{label} {key[1]} / source pid {key[0]}"}})
        pid, stream = tracks[key], kernel.get("streamId", 0)
        name = kernel.get('name') or kernel.get('copyKind') or kernel.get('type', 'kernel')
        events.append(writer.event(name=name, cat="gpu_kernel", ph="X",
                                   ts=start, dur=end - start, pid=pid, tid=stream, args=kernel))
        if (pid, stream) not in streams:
            streams.add((pid, stream))
            events.append({"name": "thread_name", "ph": "M", "pid": pid, "tid": stream,
                           "args": {"name": f"Stream {stream}"}})
        if id(kernel) in kernel_flows:
            events.append(writer.flow("f", start, pid, stream, kernel_flows[id(kernel)]))

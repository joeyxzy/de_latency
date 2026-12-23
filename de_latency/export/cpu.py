"""Observed off-CPU slices and per-thread wait totals."""
from collections import Counter, defaultdict


def append_cpu_states(events, writer, log, fallback):
    if not log.ebpf_sched_latency_events and not log.ebpf_blocked_events:
        return {}
    roles = defaultdict(set)
    offsets = dict(log.thread_mono_to_wall_offset_by_tid)
    for tid in log.eventloop_thread_tids:
        roles[tid].add("API event loop")
    for spans, label in ((log.enginecore_loop_events, "EngineCore"), (log.execute_model_span, "Worker"),
                         (log.worker_events, "Worker")):
        for item in spans:
            p = item["payload"]
            tid = p.get("tid")
            if tid:
                roles[tid].add(label)
                if p.get("pid") in log.dcu_offsets:
                    offsets[tid] = log.dcu_offsets[p["pid"]]

    totals = {}
    pid = 12001
    named = False
    for source in (log.ebpf_sched_latency_events, log.ebpf_blocked_events):
        for p in source:
            tid, start, end = p.get("tid"), p.get("start_ns"), p.get("end_ns")
            if not tid or not start or not end or end <= start:
                continue
            offset = offsets.get(tid, fallback)
            legacy_loop = not log.ebpf_blocked_events and tid in log.eventloop_thread_tids
            if tid not in totals:
                label = " / ".join(sorted(roles[tid])) or "Thread"
                totals[tid] = dict(role=label, observed_ns=Counter(), aligned=offset is not None)
                if offset is not None and not legacy_loop:
                    if not named:
                        events.append(dict(name="process_name", ph="M", pid=pid, args={"name": "Off-CPU (eBPF)"}))
                        named = True
                    events.append(dict(name="thread_name", ph="M", pid=pid, tid=tid, args={"name": f"{label} tid={tid}"}))
            reason = p.get("reason") or "Unknown"
            totals[tid]["observed_ns"][reason] += end - start
            if offset is not None and not legacy_loop:
                events.append(writer.event(reason, "cpu_off_cpu", "X", start + offset,
                                           end - start, pid, tid, args={"source_tid": tid}))
    return totals

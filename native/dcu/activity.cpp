#include "activity.h"
#include "support.h"
#include "transport.h"
#include <hip/hip_runtime_api.h>
#include <hip/amd_detail/hip_prof_str.h>
#include <roctracer/roctracer.h>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <memory>
#include <algorithm>
#include <string>
#include <unordered_map>
#include <vector>
#include <sys/syscall.h>
#include <unistd.h>

thread_local const char *pending_marker = nullptr;
ActivityState &activity_state() { static auto *s = new ActivityState; return *s; }

namespace {
// Same bit positions as TRACER_CUPTI_ACTIVITY_KINDS in the session controller.
constexpr unsigned kernels = 1 | 32, copy = 2, fill = 4, driver = 8, runtime = 16;
using Nodes = std::vector<UnifiedTraceRecord>;
struct Replay {
    std::shared_ptr<Nodes> nodes;
    Nodes timings;
};
struct Backend {
    roctracer_pool_t *pool = nullptr;
    std::atomic<unsigned> mask{0};
    std::mutex mutex;
    std::unordered_map<uint64_t, std::string> markers;
    std::unordered_map<hipGraph_t, std::shared_ptr<Nodes>> graphs;
    std::unordered_map<hipGraphExec_t, std::shared_ptr<Nodes>> executables;
    std::unordered_map<uint64_t, Replay> launches;
    bool tracking = false;
    pid_t pid = getpid();
};
Backend &backend() { static auto *b = new Backend; return *b; }

bool check(roctracer_status_t status, const char *where) {
    if (status == ROCTRACER_STATUS_SUCCESS) return true;
    tracer_log("ROCTracer %s failed: %d", where, int(status));
    return false;
}

uint64_t now() {
    timespec t{};
    clock_gettime(CLOCK_MONOTONIC, &t);
    return uint64_t(t.tv_sec) * 1000000000ULL + t.tv_nsec;
}

void arguments(UnifiedTraceRecord &r, const hip_api_data_t &api) {
    const auto &a = api.args;
    switch (r.cbid) {
    case HIP_API_ID_hipLaunchKernel: {
        auto g = a.hipLaunchKernel.numBlocks, b = a.hipLaunchKernel.dimBlocks;
        r.gridX = g.x; r.gridY = g.y; r.gridZ = g.z;
        r.blockX = b.x; r.blockY = b.y; r.blockZ = b.z;
        r.dynamicSharedMemory = a.hipLaunchKernel.sharedMemBytes;
        break;
    }
    case HIP_API_ID_hipModuleLaunchKernel: {
        const auto &m = a.hipModuleLaunchKernel;
        r.gridX = m.gridDimX; r.gridY = m.gridDimY; r.gridZ = m.gridDimZ;
        r.blockX = m.blockDimX; r.blockY = m.blockDimY; r.blockZ = m.blockDimZ;
        r.dynamicSharedMemory = m.sharedMemBytes;
        break;
    }
    case HIP_API_ID_hipExtModuleLaunchKernel: {
        const auto &m = a.hipExtModuleLaunchKernel;
        // The extended launch API reports global threads rather than blocks.
        if (!m.localWorkSizeX || !m.localWorkSizeY || !m.localWorkSizeZ) break;
        auto blocks = [](uint64_t n, uint64_t size) { return (n + size - 1) / size; };
        r.gridX = blocks(m.globalWorkSizeX, m.localWorkSizeX);
        r.gridY = blocks(m.globalWorkSizeY, m.localWorkSizeY);
        r.gridZ = blocks(m.globalWorkSizeZ, m.localWorkSizeZ);
        r.blockX = m.localWorkSizeX; r.blockY = m.localWorkSizeY; r.blockZ = m.localWorkSizeZ;
        r.dynamicSharedMemory = m.sharedMemBytes;
        break;
    }
    case HIP_API_ID_hipMemcpy:
        r.has_memory_args = 1; r.bytes = a.hipMemcpy.sizeBytes; break;
    case HIP_API_ID_hipMemcpyAsync:
        r.has_memory_args = 1; r.bytes = a.hipMemcpyAsync.sizeBytes; break;
    case HIP_API_ID_hipMemset:
        r.has_memory_args = 2; r.bytes = a.hipMemset.sizeBytes; r.memset_value = a.hipMemset.value; break;
    case HIP_API_ID_hipMemsetAsync:
        r.has_memory_args = 2; r.bytes = a.hipMemsetAsync.sizeBytes; r.memset_value = a.hipMemsetAsync.value; break;
    }
}

// DTK 26.04 can return stale kernel_name pointers for graph replays. Record
// single-stream launches during capture, before the benchmark is armed.
void graph_callback(uint32_t, uint32_t op, const void *data, void *) {
    auto &b = backend();
    if (getpid() != b.pid) return;
    const auto &api = *static_cast<const hip_api_data_t *>(data);
    const auto &a = api.args;
    thread_local std::shared_ptr<Nodes> nodes;
    thread_local hipStream_t stream;
    if (api.phase != ACTIVITY_API_PHASE_EXIT) return;
    if (op == HIP_API_ID_hipStreamBeginCapture) {
        stream = a.hipStreamBeginCapture.stream;
        nodes = std::make_shared<Nodes>();
    } else if (op == HIP_API_ID_hipStreamEndCapture && nodes) {
        auto ptr = a.hipStreamEndCapture.pGraph;
        std::lock_guard<std::mutex> guard(b.mutex);
        if (ptr && *ptr && !nodes->empty()) b.graphs[*ptr] = nodes;
        nodes.reset();
    } else if (op == HIP_API_ID_hipGraphInstantiate || op == HIP_API_ID_hipGraphInstantiateWithFlags ||
               op == HIP_API_ID_hipGraphInstantiateWithParams) {
        auto save = [&](auto &args) {
            std::lock_guard<std::mutex> guard(b.mutex);
            auto it = b.graphs.find(args.graph);
            if (args.pGraphExec && *args.pGraphExec && it != b.graphs.end())
                b.executables[*args.pGraphExec] = it->second;
        };
        if (op == HIP_API_ID_hipGraphInstantiate) save(a.hipGraphInstantiate);
        else if (op == HIP_API_ID_hipGraphInstantiateWithFlags) save(a.hipGraphInstantiateWithFlags);
        else save(a.hipGraphInstantiateWithParams);
    } else if (op == HIP_API_ID_hipGraphDestroy || op == HIP_API_ID_hipGraphExecDestroy) {
        std::lock_guard<std::mutex> guard(b.mutex);
        if (op == HIP_API_ID_hipGraphDestroy) b.graphs.erase(a.hipGraphDestroy.graph);
        else b.executables.erase(a.hipGraphExecDestroy.pGraphExec);
    } else if (nodes) {
        const char *name = nullptr;
        if (op == HIP_API_ID_hipLaunchKernel && stream == a.hipLaunchKernel.stream)
            name = hipKernelNameRefByPtr(a.hipLaunchKernel.function_address, stream);
        else if (op == HIP_API_ID_hipModuleLaunchKernel && stream == a.hipModuleLaunchKernel.stream)
            name = hipKernelNameRef(a.hipModuleLaunchKernel.f);
        else if (op == HIP_API_ID_hipExtModuleLaunchKernel && stream == a.hipExtModuleLaunchKernel.hStream)
            name = hipKernelNameRef(a.hipExtModuleLaunchKernel.f);
        else return;
        UnifiedTraceRecord r{};
        r.cbid = op;
        arguments(r, api);
        snprintf(r.name, sizeof(r.name), "%s", name && *name ? name : "unresolved_graph_kernel");
        nodes->push_back(r);
    }
}

void callback(uint32_t domain, uint32_t op, const void *data, void *arg) {
    auto &b = backend();
    if (getpid() != b.pid) return;
    const auto &api = *static_cast<const hip_api_data_t *>(data);
    graph_callback(domain, op, data, arg);
    if (op == HIP_API_ID_hipGraphLaunch && api.phase == ACTIVITY_API_PHASE_ENTER && (b.mask.load() & kernels)
        && activity_state().mode.load() != CaptureMode::Request) {
        std::lock_guard<std::mutex> guard(b.mutex);
        auto it = b.executables.find(api.args.hipGraphLaunch.graphExec);
        b.launches[api.correlation_id].nodes = it == b.executables.end() ? nullptr : it->second;
    }
    // Register before submission: pool delivery can race HIP API EXIT.
    if (pending_marker && op == HIP_API_ID_hipLaunchKernel && api.phase == ACTIVITY_API_PHASE_ENTER) {
        std::lock_guard<std::mutex> guard(b.mutex);
        b.markers[api.correlation_id] = pending_marker;
    }
    if (!(b.mask.load() & runtime)) return;
    auto &state = activity_state();
    if (!state.capture_queries && (op == HIP_API_ID_hipEventQuery || op == HIP_API_ID_hipStreamQuery ||
        op == HIP_API_ID_hipGetDevice || op == HIP_API_ID_hipGetLastError || op == HIP_API_ID_hipPeekAtLastError)) {
        if (api.phase == ACTIVITY_API_PHASE_ENTER) ++state.filtered_queries;
        return;
    }
    // DTK 26.04 HIP_API activity records can have zero begin_ns.
    struct Call { uint64_t id, start; };
    thread_local std::vector<Call> calls;
    if (api.phase == ACTIVITY_API_PHASE_ENTER) {
        calls.push_back({api.correlation_id, now()});
        return;
    }
    if (calls.empty() || calls.back().id != api.correlation_id) return;
    UnifiedTraceRecord r{};
    r.end_ns = now(); r.start_ns = calls.back().start;
    calls.pop_back();
    r.type = RECORD_TYPE_RUNTIME; r.pid = b.pid; r.tid = syscall(SYS_gettid);
    r.correlationId = api.correlation_id; r.cbid = op;
    const char *name = roctracer_op_string(domain, op, 0);
    snprintf(r.name, sizeof(r.name), "%s", name ? name : "hip_api");
    arguments(r, api);
    transport_enqueue(&r);
}

void decode(const activity_record_t &a) {
    auto &b = backend();
    const unsigned mask = b.mask.load();
    UnifiedTraceRecord r{};
    r.pid = b.pid; r.correlationId = a.correlation_id;
    r.start_ns = a.begin_ns; r.end_ns = a.end_ns;
    if (a.domain == ACTIVITY_DOMAIN_HSA_API) {
        if (!(mask & driver)) return;
        r.type = RECORD_TYPE_DRIVER; r.tid = a.thread_id; r.cbid = a.op;
    } else if (a.domain == ACTIVITY_DOMAIN_HIP_OPS) {
        r.deviceId = a.device_id; r.streamId = a.queue_id;
        if (a.op == 0) {
            if (!(mask & kernels)) return;
            r.type = RECORD_TYPE_KERNEL;
            {
                std::lock_guard<std::mutex> guard(b.mutex);
                // Skip ordinary activity before reading potentially stale graph names.
                if (activity_state().mode.load() == CaptureMode::Request && !b.markers.count(a.correlation_id)) return;
                auto it = b.launches.find(a.correlation_id);
                if (it != b.launches.end()) {
                    it->second.timings.push_back(r);
                    return;
                }
            }
            const char *name = a.kernel_name ? a.kernel_name : "kernel";
            if (strstr(name, "de_marker")) {
                std::string metadata;
                {
                    std::lock_guard<std::mutex> guard(b.mutex);
                    auto it = b.markers.find(a.correlation_id);
                    if (it != b.markers.end()) {
                        metadata = std::move(it->second);
                        b.markers.erase(it);
                    }
                }
                if (metadata.empty() || metadata.size() >= sizeof(r.name) || !r.start_ns || r.end_ns < r.start_ns) {
                    ++activity_state().driver_dropped;
                    return;
                }
                snprintf(r.name, sizeof(r.name), "de_marker:%s", metadata.c_str());
                transport_enqueue(&r);
                r.type = RECORD_TYPE_MARKER;
                snprintf(r.name, sizeof(r.name), "%s", metadata.c_str());
            } else {
                snprintf(r.name, sizeof(r.name), "%s", name);
            }
            transport_enqueue(&r);
            return;
        }
        if (a.op != 1) return; // barriers have no request attribution
    } else return;
    const char *name = roctracer_op_string(a.domain, a.op, a.kind);
    if (a.domain == ACTIVITY_DOMAIN_HIP_OPS) {
        bool memset = name && strstr(name, "Memset");
        if (!(mask & (memset ? fill : copy))) return;
        r.type = memset ? RECORD_TYPE_MEMSET : RECORD_TYPE_MEMCPY;
        r.memcpy_runtimeCorrelationId = a.correlation_id;
    }
    snprintf(r.name, sizeof(r.name), "%s", name ? name : "unknown");
    transport_enqueue(&r);
}

void consume(const char *begin, const char *end, void *) {
    if (backend().pid != getpid()) return;
    auto *r = reinterpret_cast<const activity_record_t *>(begin);
    while (reinterpret_cast<const char *>(r) < end) {
        decode(*r);
        if (!check(roctracer_next_record(r, &r), "next_record")) break;
    }
}
}

bool open_dcu() {
    auto &b = backend();
    if (b.pool) return true;
    roctracer_properties_t props{};
    props.buffer_size = 256 * 1024;
    props.buffer_callback_fun = consume;
    b.tracking = check(roctracer_enable_domain_callback(ACTIVITY_DOMAIN_HIP_API, graph_callback, nullptr), "graph tracking");
    return check(roctracer_open_pool_expl(&props, &b.pool), "open_pool");
}

void prime_hsa() {
    if (check(roctracer_enable_domain_activity_expl(ACTIVITY_DOMAIN_HSA_API, backend().pool), "prime HSA"))
        check(roctracer_disable_domain_activity(ACTIVITY_DOMAIN_HSA_API), "pause HSA");
}

bool configure_dcu(unsigned mask) {
    auto &b = backend();
    const unsigned old = b.mask.load();
    // Request mode also needs the launch callback to recover dispatch keys.
    if (!old && mask) {
        if (b.tracking) roctracer_disable_domain_callback(ACTIVITY_DOMAIN_HIP_API);
        b.tracking = false;
        if (!check(roctracer_enable_domain_callback(ACTIVITY_DOMAIN_HIP_API, callback, nullptr), "HIP callback")) return false;
    }
    auto toggle = [&](activity_domain_t domain, unsigned bits) {
        if (bool(old & bits) == bool(mask & bits)) return true;
        return check(mask & bits ? roctracer_enable_domain_activity_expl(domain, b.pool)
                                 : roctracer_disable_domain_activity(domain), "domain activity");
    };
    constexpr unsigned ops = kernels | copy | fill;
    bool ok = toggle(ACTIVITY_DOMAIN_HIP_OPS, ops);
    if (ok && !toggle(ACTIVITY_DOMAIN_HSA_API, driver)) {
        if (!(old & ops) && (mask & ops)) roctracer_disable_domain_activity(ACTIVITY_DOMAIN_HIP_OPS);
        ok = false;
    }
    if ((!old && mask && !ok) || (old && !mask)) {
        ok = check(roctracer_disable_domain_callback(ACTIVITY_DOMAIN_HIP_API), "disable callback") && ok;
        b.tracking = check(roctracer_enable_domain_callback(ACTIVITY_DOMAIN_HIP_API, graph_callback, nullptr), "graph tracking");
    }
    if (ok) b.mask.store(mask);
    return ok;
}

bool flush_dcu() { return check(roctracer_flush_activity_expl(backend().pool), "flush"); }
bool capture_markers() {
    auto &b = backend();
    return activity_state().enabled.load() && (b.mask.load() & kernels) && b.pid == getpid();
}
bool synchronize_dcu() {
    auto status = hipDeviceSynchronize();
    if (status != hipSuccess) tracer_log("hipDeviceSynchronize: %d", int(status));
    return status == hipSuccess;
}
void finish_dcu_capture() {
    auto &b = backend();
    std::lock_guard<std::mutex> guard(b.mutex);
    activity_state().driver_dropped.fetch_add(b.markers.size());
    b.markers.clear();
    size_t unresolved = 0, total = 0;
    for (auto &entry : b.launches) {
        auto &launch = entry.second;
        auto &times = launch.timings;
        std::sort(times.begin(), times.end(), [](auto &a, auto &b){ return a.start_ns < b.start_ns; });
        bool matched = launch.nodes && times.size() == launch.nodes->size();
        for (size_t i = 0; i < times.size(); ++i) {
            auto r = matched ? launch.nodes->at(i) : UnifiedTraceRecord{};
            if (!matched) strcpy(r.name, "unresolved_graph_kernel");
            if (!strcmp(r.name, "unresolved_graph_kernel")) ++unresolved;
            r.type = RECORD_TYPE_KERNEL;
            r.pid = times[i].pid; r.deviceId = times[i].deviceId; r.streamId = times[i].streamId;
            r.start_ns = times[i].start_ns; r.end_ns = times[i].end_ns; r.correlationId = entry.first;
            transport_enqueue(&r);
            ++total;
        }
    }
    tracer_log("graph launches=%zu kernels=%zu unresolved=%zu", b.launches.size(), total, unresolved);
    b.launches.clear();
}
void close_dcu() {
    auto &b = backend();
    if (b.tracking) roctracer_disable_domain_callback(ACTIVITY_DOMAIN_HIP_API);
    if (b.pool) check(roctracer_close_pool_expl(b.pool), "close_pool");
}

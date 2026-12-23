// Device tracer lifecycle and command policy. IO, activity decoding and markers
// belong to independent components; no transport socket is used on this thread.
#ifdef DE_DCU
#include "../dcu/activity.h"
#else
#include "activity.h"
#endif
#include "control_server.h"
#include "serialize.h"
#include "support.h"
#include "transport.h"
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <ctime>
#include <mutex>
#include <sstream>
#include <thread>
#include <unistd.h>

namespace {
enum Kind { Kernel = 1, Memcpy = 2, Memset = 4, Driver = 8, RuntimeApi = 16, Concurrent = 32 };
constexpr unsigned all_kinds = 63, kernel_kinds = Kernel | Concurrent;
constexpr unsigned default_kinds = Concurrent | Memcpy | Memset | Driver | RuntimeApi;
struct Runtime {
    pid_t pid = getpid();
    std::mutex mutex;
    std::condition_variable changed;
    std::thread delayed;
    bool destroying = false, registered = false;
    unsigned kinds = default_kinds;
    unsigned long long generation = 0;
    std::atomic<int64_t> clock_offset{0};
};
Runtime &runtime() { static Runtime *instance = new Runtime; return *instance; }

const char *mode_name(CaptureMode mode) {
    if (mode == CaptureMode::Request) return "request";
    return mode == CaptureMode::Full ? "full" : "operator";
}

bool parse_mode(const std::string &name, CaptureMode &mode) {
    for (auto candidate : {CaptureMode::Request, CaptureMode::Operator, CaptureMode::Full}) {
        if (name == mode_name(candidate)) { mode = candidate; return true; }
    }
    return false;
}

unsigned active_kinds(CaptureMode mode) {
    unsigned kinds = runtime().kinds;
    if (mode == CaptureMode::Request) return kinds & kernel_kinds;
    return mode == CaptureMode::Operator ? kinds & ~Driver : kinds;
}

#ifdef DE_DCU
bool set_kinds(unsigned kinds, bool enabled) {
    return configure_dcu(enabled ? kinds : 0);
}
bool flush() { return flush_dcu(); }
#else
bool check(CUptiResult status, const char *operation) {
    if (status == CUPTI_SUCCESS) return true;
    const char *text = "unknown";
    cuptiGetResultString(status, &text);
    tracer_log("%s failed: %s", operation, text);
    return false;
}

bool set_kinds(unsigned kinds, bool enabled) {
    const CUpti_ActivityKind activities[] = {CUPTI_ACTIVITY_KIND_KERNEL, CUPTI_ACTIVITY_KIND_MEMCPY,
        CUPTI_ACTIVITY_KIND_MEMSET, CUPTI_ACTIVITY_KIND_DRIVER, CUPTI_ACTIVITY_KIND_RUNTIME,
        CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL};
    bool ok = true;
    for (unsigned index = 0; index < 6; ++index)
        if (kinds & (1u << index))
            ok = check(enabled ? cuptiActivityEnable(activities[index]) : cuptiActivityDisable(activities[index]),
                       enabled ? "cuptiActivityEnable" : "cuptiActivityDisable") && ok;
    return ok;
}

bool flush() { return check(cuptiActivityFlushAll(CUPTI_ACTIVITY_FLAG_FLUSH_FORCED), "cuptiActivityFlushAll"); }
#endif

bool disable(bool graceful) {
    auto &state = activity_state();
    if (!state.enabled.load()) return true;
    bool ok = true;
    if (graceful) {
#ifdef DE_DCU
        ok = synchronize_dcu();
#else
        CUcontext context = nullptr;
        if (cuCtxGetCurrent(&context) == CUDA_SUCCESS && context) cuCtxSynchronize();
#endif
    }
    ok = flush() && ok;
    ok = set_kinds(all_kinds, false) && ok;
    ok = flush() && ok;
    state.enabled.store(false);
#ifdef DE_DCU
    finish_dcu_capture();
#endif
    return ok;
}

bool enable() {
    auto &state = activity_state();
    auto &owner = runtime();
    if (state.enabled.load()) return true;
#ifdef DE_DCU
    if (!open_dcu()) return false;
    owner.registered = true;
    timespec before{}, after{}, mono{};
    clock_gettime(CLOCK_REALTIME, &before);
    clock_gettime(CLOCK_MONOTONIC, &mono);
    uint64_t timestamp = uint64_t(mono.tv_sec) * 1000000000ULL + mono.tv_nsec;
#else
    if (!check(cuptiSetThreadIdType(CUPTI_ACTIVITY_THREAD_ID_TYPE_SYSTEM), "cuptiSetThreadIdType")) return false;
    if (!owner.registered) {
        if (!check(cuptiActivityRegisterCallbacks(bufferRequested, bufferCompleted), "cuptiActivityRegisterCallbacks"))
            return false;
        owner.registered = true;
    }
    timespec before{}, after{};
    uint64_t timestamp = 0;
    clock_gettime(CLOCK_REALTIME, &before);
    if (!check(cuptiGetTimestamp(&timestamp), "cuptiGetTimestamp")) return false;
#endif
    clock_gettime(CLOCK_REALTIME, &after);
    int64_t left = int64_t(before.tv_sec) * 1000000000LL + before.tv_nsec;
    int64_t right = int64_t(after.tv_sec) * 1000000000LL + after.tv_nsec;
    owner.clock_offset.store(left + (right - left) / 2 - int64_t(timestamp));
    unsigned kinds = active_kinds(state.mode.load());
    if (!set_kinds(kinds, true)) { set_kinds(kinds, false); return false; }
    state.enabled.store(true);
    ++owner.generation;
    return true;
}

std::string status(const char *prefix) {
    auto &owner = runtime();
    auto &state = activity_state();
    char text[512];
    snprintf(text, sizeof(text),
        "%s state=%s capture_mode=%s generation=%llu subscriber=no activity_callbacks=%s pid=%d socket=%s ring_dropped=%llu zmq_dropped=%llu cupti_dropped=%llu filtered_queries=%llu\n",
        prefix, state.enabled.load() ? "on" : "off", mode_name(state.mode.load()),
        owner.generation, owner.registered ? "yes" : "no", getpid(),
        control_socket_path()[0] ? control_socket_path() : "<disabled>", transport_ring_dropped(),
        transport_send_dropped(), state.driver_dropped.load(), state.filtered_queries.load());
    return text;
}

std::string command(const std::string &text) {
    std::lock_guard<std::mutex> lock(runtime().mutex);
    auto &state = activity_state();
    if (text == "status") return status("ok");
    if (text == "on" || text == "enable") return status(enable() ? "ok" : "error=enable_failed");
    if (text == "off" || text == "disable" || text == "off graceful" || text == "disable graceful") {
        bool ok = disable(true);
        bool drained = transport_drain(30000);
        return status(ok && drained ? "ok" : "error=disable_or_drain_failed");
    }
    if (text == "off fast" || text == "disable fast") return status(disable(false) ? "ok" : "error=disable_failed");
    if (text == "flush") return status(!state.enabled.load() || flush() ? "ok" : "error=flush_failed");
    if (text.rfind("capture_mode ", 0) == 0) {
        CaptureMode desired;
        if (!parse_mode(text.substr(13), desired)) return status("error=invalid_capture_mode");
        auto previous = state.mode.load();
        if (previous == desired) return status("ok");
        // Finish pending graph replays under their original capture policy.
        bool running = state.enabled.load();
        if (running && !disable(true)) return status("error=disable_failed");
        state.mode.store(desired);
        if (running && !enable()) {
            state.mode.store(previous);
            enable();
            return status("error=capture_mode_failed");
        }
        return status("ok");
    }
    return "error=unknown_command\n";
}

void tick() {
    std::unique_lock<std::mutex> lock(runtime().mutex, std::try_to_lock);
    if (lock.owns_lock() && activity_state().enabled.load()) {
#ifdef DE_DCU
        flush();
#else
        check(cuptiActivityFlushAll(0), "periodic flush");
#endif
    }
}

bool encode(const UnifiedTraceRecord *record, char *buffer, size_t size) {
    const char *names[] = {"kernel", "memcpy", "runtime", "driver", "memset", "marker"};
    const char *name = unsigned(record->type) < 6 ? names[record->type] : "unknown";
    return serialize_record(record, name, runtime().clock_offset.load(), transport_ring_dropped() +
                            transport_send_dropped() + activity_state().driver_dropped.load(), buffer, size);
}

unsigned configured_kinds() {
    const char *text = getenv("TRACER_CUPTI_ACTIVITY_KINDS");
    if (!text || !*text) return default_kinds;
    unsigned result = 0;
    std::stringstream stream(text);
    std::string token;
    const char *names[] = {"kernel", "memcpy", "memset", "driver", "runtime", "concurrent_kernel"};
    while (std::getline(stream, token, ',')) {
        size_t first = token.find_first_not_of(" \t"), last = token.find_last_not_of(" \t");
        if (first == std::string::npos) continue;
        token = token.substr(first, last - first + 1);
        if (token == "all") result = all_kinds;
        for (unsigned index = 0; index < 6; ++index) if (token == names[index]) result |= 1u << index;
    }
    return result ? result : default_kinds;
}
}

__attribute__((constructor)) void initCuptiTracer() {
    auto &owner = runtime();
    auto &state = activity_state();
    state.capture_queries = read_env_bool("TRACER_CUPTI_CAPTURE_QUERIES", 0);
    CaptureMode mode = CaptureMode::Operator;
    const char *setting = getenv("DE_LATENCY_CAPTURE_MODE");
    if (setting && !parse_mode(setting, mode)) tracer_log("Invalid DE_LATENCY_CAPTURE_MODE; using operator");
    state.mode.store(mode);
    owner.kinds = configured_kinds();
#ifdef DE_DCU
    // DTK installs HSA interceptors only before the first HIP initialization.
    // Prime registration without opening a capture generation or sending events.
    if ((owner.kinds & Driver) && open_dcu()) prime_hsa();
#endif
    transport_start(encode);
    control_start(command, tick);
    if (!read_env_bool("TRACER_CUPTI_START_ENABLED", 1)) return;
    int delay = read_env_int("TRACER_CUPTI_START_DELAY_SEC", 15, 0, 300);
    if (!delay) { std::lock_guard<std::mutex> lock(owner.mutex); enable(); return; }
    owner.delayed = std::thread([delay] {
        auto &owner = runtime();
        std::unique_lock<std::mutex> lock(owner.mutex);
        if (!owner.changed.wait_for(lock, std::chrono::seconds(delay), [&] { return owner.destroying; })) enable();
    });
}

__attribute__((destructor)) void deinitCuptiTracer() {
    auto &owner = runtime();
    if (getpid() != owner.pid) return;
    { std::lock_guard<std::mutex> lock(owner.mutex); owner.destroying = true; }
    owner.changed.notify_all();
    if (owner.delayed.joinable()) owner.delayed.join();
    control_stop();
#ifdef DE_DCU
    { std::lock_guard<std::mutex> lock(owner.mutex); disable(false); close_dcu(); }
#else
    { std::lock_guard<std::mutex> lock(owner.mutex); disable(true); }
#endif
    transport_stop();
}

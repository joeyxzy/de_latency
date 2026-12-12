#include <hip/hip_runtime.h>
#define DE_DCU
#include "activity.h"

extern "C" __global__ void de_marker() { return; }

extern "C" int de_marker_push(void *stream, const char *metadata) {
    if (!metadata) return -1;
    if (!capture_markers()) return 0;
    // HIP calls the launch callback synchronously on the submitting thread.
    // Keep the grid constant even after millions of steps.
    pending_marker = metadata;
    auto rc = hipLaunchKernel(reinterpret_cast<const void *>(de_marker), dim3(1), dim3(1),
                              nullptr, 0, reinterpret_cast<hipStream_t>(stream));
    pending_marker = nullptr;
    return int(rc);
}

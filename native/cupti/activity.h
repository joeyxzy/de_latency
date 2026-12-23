#pragma once
#include <atomic>
#ifndef DE_DCU
#include <cupti.h>
#endif

enum class CaptureMode { Request, Operator, Full };

struct ActivityState {
    std::atomic<bool> enabled{false};
    std::atomic<CaptureMode> mode{CaptureMode::Operator};
    std::atomic<unsigned long long> filtered_queries{0}, driver_dropped{0};
    bool capture_queries = false;
};
ActivityState &activity_state();
#ifndef DE_DCU
void CUPTIAPI bufferRequested(uint8_t **buffer, size_t *size, size_t *max_records);
void CUPTIAPI bufferCompleted(CUcontext context, uint32_t stream, uint8_t *buffer, size_t size, size_t valid);
#endif

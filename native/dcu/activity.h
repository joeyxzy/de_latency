#pragma once
#include "../cupti/activity.h"

bool open_dcu();
void prime_hsa();
bool configure_dcu(unsigned kinds);
bool flush_dcu();
bool synchronize_dcu();
void finish_dcu_capture();
bool capture_markers();
void close_dcu();
extern thread_local const char *pending_marker;

/**
 * @file src/common/platform/cpu_affinity.hpp
 * @brief 后台 I/O 泵线程绑核辅助（Linux pthread_setaffinity_np / macOS thread_policy_set 提示）。
 */
#pragma once

#include <limits>
#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/thread_policy.h>
#endif

namespace salias::platform {

inline bool pin_current_thread_to_cpu(int cpu_index) noexcept {
    if (cpu_index < 0) return true;
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (cpu_index >= CPU_SETSIZE) return false;
    CPU_SET(cpu_index, &set);
    return ::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set) == 0;
#elif defined(__APPLE__)
    if (cpu_index == std::numeric_limits<int>::max()) return false;
    thread_affinity_policy_data_t policy{cpu_index + 1};
    const thread_t thread = ::mach_thread_self();
    const kern_return_t rc =
        ::thread_policy_set(thread, THREAD_AFFINITY_POLICY,
                            reinterpret_cast<thread_policy_t>(&policy), 1);
    (void)::mach_port_deallocate(::mach_task_self(), thread);
    return rc == KERN_SUCCESS;
#else
    (void)cpu_index;
    return false;
#endif
}

}  // namespace salias::platform

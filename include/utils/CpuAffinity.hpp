#pragma once

#include <string>
#include <vector>

// 当前进程允许使用的 CPU 列表（受 taskset / cpuset 限制）。
std::vector<int> current_allowed_cpus();

// 把当前线程绑定到指定 CPU 或 CPU 集合。
// 成功返回 true；失败返回 false，errno 中保留失败原因。
bool pin_current_thread(int cpu);
bool pin_current_thread(const std::vector<int>& cpus);

// 便于日志输出的 "0,2,4,6" 格式。
std::string cpu_list_to_string(const std::vector<int>& cpus);
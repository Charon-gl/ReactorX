#include "utils/CpuAffinity.hpp"

#include <pthread.h>
#include <sched.h>

#include <cerrno>
#include <cstring>

std::vector<int> current_allowed_cpus()
{
    cpu_set_t set;
    CPU_ZERO(&set);

    if (sched_getaffinity(0, sizeof(set), &set) != 0)
        return {};

    std::vector<int> cpus;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu)
    {
        if (CPU_ISSET(cpu, &set))
            cpus.push_back(cpu);
    }

    return cpus;
}

bool pin_current_thread(int cpu)
{
    if (cpu < 0 || cpu >= CPU_SETSIZE)
    {
        errno = EINVAL;
        return false;
    }

    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);

    int ret = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
    if (ret != 0)
    {
        errno = ret;
        return false;
    }

    return true;
}

bool pin_current_thread(const std::vector<int>& cpus)
{
    if (cpus.empty())
    {
        errno = EINVAL;
        return false;
    }

    cpu_set_t set;
    CPU_ZERO(&set);

    for (int cpu : cpus)
    {
        if (cpu < 0 || cpu >= CPU_SETSIZE)
        {
            errno = EINVAL;
            return false;
        }
        CPU_SET(cpu, &set);
    }

    int ret = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
    if (ret != 0)
    {
        errno = ret;
        return false;
    }

    return true;
}

std::string cpu_list_to_string(const std::vector<int>& cpus)
{
    std::string result;
    for (size_t i = 0; i < cpus.size(); ++i)
    {
        if (i != 0)
            result.push_back(',');
        result.append(std::to_string(cpus[i]));
    }
    return result;
}
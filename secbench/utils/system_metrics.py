"""Canonical host-system metric sampling and flattened schema definitions."""

import psutil


SYSTEM_METRIC_FIELDS = (
    ("sys_cpu_times", (
        "user", "nice", "system", "idle", "iowait", "irq", "softirq",
        "steal", "guest", "guest_nice",
    )),
    ("sys_cpu_percent", None),
    ("sys_cpu_times_percent", (
        "user", "nice", "system", "idle", "iowait", "irq", "softirq",
        "steal", "guest", "guest_nice",
    )),
    ("sys_cpu_stats", (
        "ctx_switches", "interrupts", "soft_interrupts", "syscalls",
    )),
    ("sys_cpu_freq", ("current", "min", "max")),
    ("sys_virtual_memory", (
        "total", "available", "percent", "used", "free", "active",
        "inactive", "buffers", "cached", "shared", "slab",
    )),
    ("sys_swap_memory", ("total", "used", "free", "percent", "sin", "sout")),
    ("sys_disk_io_counters", (
        "read_count", "write_count", "read_bytes", "write_bytes",
        "read_time", "write_time",
    )),
    ("sys_net_io_counters", (
        "bytes_sent", "bytes_recv", "packets_sent", "packets_recv",
        "errin", "errout", "dropin", "dropout",
    )),
)


def sample_host_metrics():
    """Return one host-system sample using the canonical ``sys_*`` schema."""
    cpu_times = psutil.cpu_times(percpu=False)
    cpu_percent = psutil.cpu_percent(interval=None, percpu=False)
    cpu_times_percent = psutil.cpu_times_percent(interval=None, percpu=False)
    cpu_stats = psutil.cpu_stats()
    cpu_freq = psutil.cpu_freq(percpu=False)
    virtual_memory = psutil.virtual_memory()
    swap_memory = psutil.swap_memory()
    disk_io = psutil.disk_io_counters(perdisk=False)
    net_io = psutil.net_io_counters(pernic=False)

    return {
        "sys_cpu_times": {
            "user": getattr(cpu_times, "user", 0),
            "nice": getattr(cpu_times, "nice", 0),
            "system": getattr(cpu_times, "system", 0),
            "idle": getattr(cpu_times, "idle", 0),
            "iowait": getattr(cpu_times, "iowait", 0),
            "irq": getattr(cpu_times, "irq", 0),
            "softirq": getattr(cpu_times, "softirq", 0),
            "steal": getattr(cpu_times, "steal", 0),
            "guest": getattr(cpu_times, "guest", 0),
            "guest_nice": getattr(cpu_times, "guest_nice", 0),
        },
        "sys_cpu_percent": cpu_percent,
        "sys_cpu_times_percent": {
            "user": getattr(cpu_times_percent, "user", 0),
            "nice": getattr(cpu_times_percent, "nice", 0),
            "system": getattr(cpu_times_percent, "system", 0),
            "idle": getattr(cpu_times_percent, "idle", 0),
            "iowait": getattr(cpu_times_percent, "iowait", 0),
            "irq": getattr(cpu_times_percent, "irq", 0),
            "softirq": getattr(cpu_times_percent, "softirq", 0),
            "steal": getattr(cpu_times_percent, "steal", 0),
            "guest": getattr(cpu_times_percent, "guest", 0),
            "guest_nice": getattr(cpu_times_percent, "guest_nice", 0),
        },
        "sys_cpu_stats": {
            "ctx_switches": getattr(cpu_stats, "ctx_switches", 0),
            "interrupts": getattr(cpu_stats, "interrupts", 0),
            "soft_interrupts": getattr(cpu_stats, "soft_interrupts", 0),
            "syscalls": getattr(cpu_stats, "syscalls", 0),
        },
        "sys_cpu_freq": ({
            "current": getattr(cpu_freq, "current", 0),
            "min": getattr(cpu_freq, "min", 0),
            "max": getattr(cpu_freq, "max", 0),
        } if cpu_freq else {}),
        "sys_virtual_memory": {
            "total": getattr(virtual_memory, "total", 0),
            "available": getattr(virtual_memory, "available", 0),
            "percent": getattr(virtual_memory, "percent", 0),
            "used": getattr(virtual_memory, "used", 0),
            "free": getattr(virtual_memory, "free", 0),
            "active": getattr(virtual_memory, "active", 0),
            "inactive": getattr(virtual_memory, "inactive", 0),
            "buffers": getattr(virtual_memory, "buffers", 0),
            "cached": getattr(virtual_memory, "cached", 0),
            "shared": getattr(virtual_memory, "shared", 0),
            "slab": getattr(virtual_memory, "slab", 0),
        },
        "sys_swap_memory": {
            "total": getattr(swap_memory, "total", 0),
            "used": getattr(swap_memory, "used", 0),
            "free": getattr(swap_memory, "free", 0),
            "percent": getattr(swap_memory, "percent", 0),
            "sin": getattr(swap_memory, "sin", 0),
            "sout": getattr(swap_memory, "sout", 0),
        },
        "sys_disk_io_counters": ({
            "read_count": getattr(disk_io, "read_count", 0),
            "write_count": getattr(disk_io, "write_count", 0),
            "read_bytes": getattr(disk_io, "read_bytes", 0),
            "write_bytes": getattr(disk_io, "write_bytes", 0),
            "read_time": getattr(disk_io, "read_time", 0),
            "write_time": getattr(disk_io, "write_time", 0),
        } if disk_io else {}),
        "sys_net_io_counters": ({
            "bytes_sent": getattr(net_io, "bytes_sent", 0),
            "bytes_recv": getattr(net_io, "bytes_recv", 0),
            "packets_sent": getattr(net_io, "packets_sent", 0),
            "packets_recv": getattr(net_io, "packets_recv", 0),
            "errin": getattr(net_io, "errin", 0),
            "errout": getattr(net_io, "errout", 0),
            "dropin": getattr(net_io, "dropin", 0),
            "dropout": getattr(net_io, "dropout", 0),
        } if net_io else {}),
    }

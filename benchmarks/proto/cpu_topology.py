"""EXPERIMENT (#322, not merged): which logical CPUs share a physical core.

    python benchmarks/proto/cpu_topology.py         prints JSON: [[0, 1], [2, 3], ...]

Windows: GetLogicalProcessorInformationEx(RelationProcessorCore). Linux:
/sys/devices/system/cpu/cpu*/topology/thread_siblings_list.
"""
import json
import os
import sys


def windows_groups():
    import ctypes
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    RelationProcessorCore = 0
    size = wintypes.DWORD(0)
    k32.GetLogicalProcessorInformationEx(RelationProcessorCore, None, ctypes.byref(size))
    buf = ctypes.create_string_buffer(size.value)
    if not k32.GetLogicalProcessorInformationEx(RelationProcessorCore, buf, ctypes.byref(size)):
        raise OSError(ctypes.get_last_error(), "GetLogicalProcessorInformationEx")
    groups, off = [], 0
    raw = buf.raw
    while off < size.value:
        relationship = int.from_bytes(raw[off:off + 4], "little")
        rec_size = int.from_bytes(raw[off + 4:off + 8], "little")
        if relationship == RelationProcessorCore:
            # PROCESSOR_RELATIONSHIP: Flags(1) EfficiencyClass(1) Reserved(20) GroupCount(2) GroupMask[]
            body = off + 8
            group_count = int.from_bytes(raw[body + 22:body + 24], "little")
            gm = body + 24
            cpus = []
            for g in range(group_count):
                mask = int.from_bytes(raw[gm + g * 16:gm + g * 16 + 8], "little")
                group = int.from_bytes(raw[gm + g * 16 + 8:gm + g * 16 + 10], "little")
                cpus += [group * 64 + i for i in range(64) if mask >> i & 1]
            groups.append(sorted(cpus))
        off += rec_size
    return sorted(groups)


def linux_groups():
    seen, groups = set(), []
    base = "/sys/devices/system/cpu"
    for name in sorted(os.listdir(base)):
        if not (name.startswith("cpu") and name[3:].isdigit()):
            continue
        path = os.path.join(base, name, "topology", "thread_siblings_list")
        if not os.path.exists(path):
            continue
        cpus = []
        for part in open(path).read().strip().split(","):
            a, _, b = part.partition("-")
            cpus += list(range(int(a), int(b or a) + 1))
        key = tuple(sorted(cpus))
        if key not in seen:
            seen.add(key)
            groups.append(list(key))
    return sorted(groups)


def groups():
    return windows_groups() if sys.platform == "win32" else linux_groups()


if __name__ == "__main__":
    print(json.dumps(groups()))

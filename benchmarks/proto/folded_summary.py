"""EXPERIMENT (#322): summarise folded stacks (inferno/bcc format) as text for a CI log.

    python benchmarks/proto/folded_summary.py <file.folded> [top]

Prints the total, the functions with the most samples at the top of the stack (self), the
frames with the most samples anywhere in the stack (inclusive), and the heaviest stacks
reduced to their AwanFS, std, tokio, hyper and kernel frames.
"""
import collections
import re
import sys

KEEP = re.compile(r"s3_server|awanfs|tokio|hyper|std::|parking_lot|core::|alloc::|\[k\]|sys_|futex|fsync|fdatasync|epoll|tcp_|_raw_spin|schedule|io_uring|memcpy|memmove|crc|md5|sha|ring::")


def clean(frame):
    frame = re.sub(r"<[^<>]*>", "", frame)
    frame = re.sub(r"::h[0-9a-f]{16}$", "", frame)
    return frame.replace("{{closure}}", "{c}")[:110]


def main():
    path = sys.argv[1]
    top = int(sys.argv[2]) if len(sys.argv) > 2 else 25
    stacks = []
    for line in open(path, encoding="utf-8", errors="replace"):
        line = line.rstrip("\n")
        if not line or " " not in line:
            continue
        stack, _, n = line.rpartition(" ")
        try:
            stacks.append((stack.split(";"), int(n)))
        except ValueError:
            continue
    total = sum(n for _, n in stacks)
    print(f"== {path}: {total} samples (or microseconds), {len(stacks)} distinct stacks")
    if not total:
        return
    self_c, incl = collections.Counter(), collections.Counter()
    for frames, n in stacks:
        self_c[clean(frames[-1])] += n
        for f in set(clean(f) for f in frames):
            incl[f] += n
    print(f"-- self (top of stack), top {top}")
    for f, n in self_c.most_common(top):
        print(f"{100 * n / total:6.2f}%  {f}")
    print(f"-- inclusive, AwanFS/tokio/hyper/std frames, top {top * 2}")
    shown = 0
    for f, n in incl.most_common():
        if re.search(r"s3_server|awanfs|hyper::|tokio::|parking_lot|fsync|fdatasync|sync_data|futex|Condvar|Mutex|RwLock", f):
            print(f"{100 * n / total:6.2f}%  {f}")
            shown += 1
            if shown >= top * 2:
                break
    print(f"-- heaviest stacks (reduced), top {top}")
    reduced = collections.Counter()
    for frames, n in stacks:
        r = [clean(f) for f in frames if KEEP.search(f)]
        r = [f for i, f in enumerate(r) if i == 0 or f != r[i - 1]]
        reduced[" ; ".join(r[-8:])] += n
    for s, n in reduced.most_common(top):
        print(f"{100 * n / total:6.2f}%  {s}")


if __name__ == "__main__":
    main()

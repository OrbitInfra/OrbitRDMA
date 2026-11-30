"""Run paired shared-CQ SENDs against one byte-checking receiver on Linux."""

import argparse
import json
import os
import re
import statistics
import subprocess
from pathlib import Path


def pair(server, client, cpus, args, stages):
    common = list(map(str, args))
    # timeout covers a peer that stops before printing its listening address.
    command = ["timeout", "-k", "2", "150", "taskset", "-c"]
    with subprocess.Popen(
        [*command, str(cpus[0]), server, "listen", "127.0.0.1:0", *common],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as peer:
        try:
            line = peer.stdout.readline().strip()
            addr = re.fullmatch(r"LISTEN (127[.]0[.]0[.]1:\d+)", line)
            if not addr:
                raise RuntimeError(
                    f"receiver failed to listen: {line} {peer.stderr.read()}"
                )
            sender = subprocess.run(
                [*command, str(cpus[1]), client, "connect", addr[1], *common],
                check=False,
                capture_output=True,
                text=True,
            )
            if sender.returncode:
                raise RuntimeError(f"{client}: {sender.stdout} {sender.stderr}")
            out, err = peer.communicate(timeout=10)
            if peer.returncode:
                raise RuntimeError(f"receiver: {out} {err}")
        finally:
            if peer.poll() is None:
                peer.terminate()
                peer.communicate(timeout=5)
    lines = sender.stdout.splitlines()
    if len(lines) != (2 if stages else 1):
        raise RuntimeError(f"unexpected sender output: {lines!r}")
    tx = re.fullmatch(r"TX( (?:\d+)){12}", lines[0])
    rx = re.fullmatch(r"RX (\d+) (\d+)", out.strip())
    if not tx or not rx:
        raise RuntimeError(f"invalid receipts: {sender.stdout!r} {out!r}")
    n, wall, cpu, p50, p99, peak, area, multi, polls, empty, live_refills, refills = (
        map(int, tx[0].split()[1:])
    )
    size, qps, depth, _, count = args
    if n != qps * count or int(rx[1]) != n or peak != qps * depth:
        raise RuntimeError("missing bytes, completions or outstanding sends")
    if not (
        0 < p50 <= p99 <= wall and 0 < cpu and int(rx[2]) > 0 and 0 <= empty < polls
    ):
        raise RuntimeError("invalid timing or poll counters")
    if (qps > 1) != (multi > 0) or multi > wall or area > wall * peak:
        raise RuntimeError("invalid shared-QP occupancy")
    if not 0 <= live_refills <= refills or (qps * depth > 32 and not live_refills):
        raise RuntimeError("busy CQ never refilled while sends remained outstanding")
    timing = {}
    if stages:
        detail = re.fullmatch(r"STAGES (\d+) (\d+)", lines[1])
        if not detail:
            raise RuntimeError(f"missing stage timing: {lines[1]!r}")
        post_ns, poll_ns = map(int, detail.groups())
        if min(post_ns, poll_ns) <= 0 or post_ns + poll_ns > wall:
            raise RuntimeError("invalid stage clocks")
        timing = {"post_ns_per_send": post_ns / n, "poll_ns_per_send": poll_ns / n}
    return {
        **timing,
        "refills": refills,
        "live_refills": live_refills,
        "live_refill_fraction": live_refills / refills if refills else 0,
        "sends": n,
        "wall_ns": wall,
        "tx_cpu_ns": cpu,
        "rx_cpu_ns": int(rx[2]),
        "polls": polls,
        "empty_polls": empty,
        "outstanding_peak": peak,
        "outstanding_mean": area / wall,
        "multi_qp_fraction": multi / wall,
        "p50_us": p50 / 1000,
        "p99_us": p99 / 1000,
        "mib_s": n * size * 1e9 / (wall * 2**20),
        "completions_s": n * 1e9 / wall,
        "completions_per_tx_cpu_s": n * 1e9 / cpu,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--build",
        action="append",
        required=True,
        metavar="LABEL=DIR",
        help="directory containing shared-orbit and shared-verbs release binaries",
    )
    parser.add_argument(
        "--receiver",
        type=Path,
        help="fixed receiver (default: first build's shared-verbs)",
    )
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cpus", nargs=2, type=int, metavar=("RX", "TX"))
    parser.add_argument("--sizes", nargs="+", type=int, default=[64, 4096, 1048576])
    parser.add_argument(
        "--shapes",
        nargs="+",
        default=["1x1", "1x8", "4x1", "4x8", "4x16"],
        help="QP count x sender depth per QP",
    )
    parser.add_argument(
        "--stages",
        action="store_true",
        help="require send-stages instrumented sender binaries",
    )
    args = parser.parse_args()
    builds = dict(item.split("=", 1) for item in args.build)
    if len(builds) != len(args.build) or args.rounds < 1:
        parser.error("use unique build labels and at least one round")
    available = sorted(os.sched_getaffinity(0))
    cpus = args.cpus or available[-2:]
    if len(set(cpus)) != 2 or any(cpu not in available for cpu in cpus):
        parser.error("two distinct available CPUs required")
    receiver = args.receiver or Path(next(iter(builds.values()))) / "shared-verbs"
    cases = []
    for size in args.sizes:
        for shape in args.shapes:
            qps, depth = map(int, shape.split("x"))
            if not (
                16 <= size <= 2**20
                and 1 <= qps <= 32
                and 1 <= depth <= 64
                and qps * depth <= 256
            ):
                parser.error("unsupported message size or queue shape")
            total = max(256, min(16384, 32 * 2**20 // size))
            count = max(8 * depth, total // qps)
            warm = max(2 * depth, count // 8)
            cases.append((size, qps, depth, warm, count))
    rows = []
    args.out.mkdir(parents=True, exist_ok=True)
    # Preserve completed samples on any failure. Never mix output from separate runs.
    with (args.out / "samples.jsonl").open("x") as record:
        for round_no in range(args.rounds):
            shift = round_no % len(cases)
            rotated = cases[shift:] + cases[:shift]
            for case in rotated:
                case_index = cases.index(case)
                labels = list(builds)
                if (round_no + case_index) % 2:
                    labels.reverse()
                for label in labels:
                    label_index = list(builds).index(label)
                    order = (
                        ["verbs", "orbit"]
                        if (round_no + case_index + label_index) % 2 == 0
                        else ["orbit", "verbs"]
                    )
                    for impl in order:
                        row = pair(
                            receiver,
                            Path(builds[label]) / f"shared-{impl}",
                            cpus,
                            case,
                            args.stages,
                        )
                        row.update(
                            run_index=len(rows) + 1,
                            round=round_no + 1,
                            toolchain=label,
                            impl=impl,
                            bytes=case[0],
                            qps=case[1],
                            depth=case[2],
                            warm_per_qp=case[3],
                            rx_cpu=cpus[0],
                            tx_cpu=cpus[1],
                        )
                        record.write(json.dumps(row) + "\n")
                        record.flush()
                        rows.append(row)
            print(f"passed paired round {round_no + 1}/{args.rounds}", flush=True)
    fields = [
        "p50_us",
        "p99_us",
        "mib_s",
        "completions_s",
        "completions_per_tx_cpu_s",
        "outstanding_peak",
        "outstanding_mean",
        "multi_qp_fraction",
        "live_refill_fraction",
    ]
    if args.stages:
        fields.extend(["post_ns_per_send", "poll_ns_per_send"])
    groups = {}
    for row in rows:
        key = (row["toolchain"], row["bytes"], row["qps"], row["depth"])
        groups.setdefault(key, {}).setdefault(row["impl"], []).append(row)
    summary = []
    for (tc, size, qps, depth), backends in sorted(groups.items()):
        if any(len(x) != args.rounds for x in backends.values()):
            raise RuntimeError("incomplete pair")
        med = {
            impl: {f: statistics.median(r[f] for r in runs) for f in fields}
            for impl, runs in backends.items()
        }
        ratios = [
            a["completions_s"] / b["completions_s"]
            for a, b in zip(backends["orbit"], backends["verbs"])
        ]
        summary.append(
            {
                "toolchain": tc,
                "bytes": size,
                "qps": qps,
                "depth": depth,
                "rounds": args.rounds,
                "median": med,
                "paired_rate_ratio_median": statistics.median(ratios),
                "paired_rate_ratio_min": min(ratios),
                "paired_rate_ratio_max": max(ratios),
            }
        )
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()

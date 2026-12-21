"""cloudbench: run the AgriStream experiments from AWS CloudShell (Python 3.9+, standard library + boto3).

    python3 -m cloudbench.bench scenarios                 list the scenarios
    python3 -m cloudbench.bench precheck                  is the deployment ready?
    python3 -m cloudbench.bench run <label> --scenario steady
    python3 -m cloudbench.bench suite                     every scenario in order, skipping finished ones
    python3 -m cloudbench.bench cost                      hourly price of this stack (Price List API)
    python3 -m cloudbench.bench report                    results/report.md + report.csv
    python3 -m cloudbench.bench cwjson                    CloudWatch graph JSON for the screenshots

Results go to results/<architecture>/<label>/. Run inside tmux: `tmux new -A -s run`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import precheck as pre
from .deploy import ROOT, Aws, BenchError, Deployment, load_deployment
from .events import build_plan, expected_counts, probe_message
from .scenarios import SCENARIOS, SUITE

RESULTS = Path(os.getenv("CLOUDBENCH_RESULTS", ROOT / "results"))


def log(text: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {text}", flush=True)


def save(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def seed_for(label: str) -> int:
    return int(hashlib.sha256(label.encode()).hexdigest()[:8], 16)


def run_dir(dep: Deployment, label: str) -> Path:
    return RESULTS / dep.architecture / label


# -- commands -------------------------------------------------------------------------------------------
def cmd_scenarios(_args) -> int:
    for name in SUITE:
        s = SCENARIOS[name]
        extras = [f"{k}={v}%" for k, v in (("dup", s.duplicate_pct), ("out_of_range", s.out_of_range_pct),
                                            ("bad_schema", s.bad_schema_pct), ("mismatch", s.mismatch_pct)) if v]
        if s.security_probes:
            extras.append("security probes")
        if s.fault:
            extras.append(f"fault {s.fault[0]} at {s.fault[1]}s")
        print(f"{name:<15} {s.rate:>5.0f} msg/s × {s.duration:>4d}s  {', '.join(extras):<55} {s.purpose}")
    return 0


def cmd_precheck(args) -> int:
    dep = load_deployment(args.outputs)
    result = pre.run(dep, Aws(dep.region))
    print(f"Deployment {dep.architecture}, prefix {dep.prefix}")
    print(pre.format_checks(result))
    save(RESULTS / dep.architecture / "precheck-latest.json", result)
    return 0 if result["ok"] else 2


def cmd_cost(args) -> int:
    from .cost import estimate

    dep = load_deployment(args.outputs)
    result = estimate(dep, Aws(dep.region))
    save(RESULTS / dep.architecture / "cost.json", result)
    for item in result["items"]:
        price = "not found" if item["usd_per_hour"] is None else f"{item['usd_per_hour']:.4f} USD/h"
        print(f"  {item['item']:<32} {price:>16}  ({item['source']})")
    print(f"  {'total':<32} {result['usd_per_hour']:>12.4f} USD/h  ≈ {result['usd_per_month_24x7']} USD/month 24x7")
    return 0


def cmd_cwjson(args) -> int:
    from .cloudwatch import console_sources

    dep = load_deployment(args.outputs)
    runs = []
    for path in sorted((RESULTS / dep.architecture).glob("*/summary.json")):
        summary = json.loads(path.read_text())
        if summary.get("started_at") and summary.get("ended_at"):
            runs.append({"label": summary["label"], "start": summary["started_at"][:19] + "Z", "end": summary["ended_at"][:19] + "Z"})
    sources = console_sources(dep, runs)
    for name, source in sources.items():
        path = RESULTS / dep.architecture / f"cloudwatch-source-{name}.json"
        save(path, source)
        print(f"--- {path} (CloudWatch > Metrics > All metrics > Graphed metrics > Source: paste, Update)")
        print(json.dumps(source, indent=2))
    return 0


def cmd_report(args) -> int:
    from .report import short_table, write

    result = write(RESULTS)
    print(f"{result['rows']} finished runs -> {result['markdown']}, {result['csv']}")
    if getattr(args, "short", False):
        print(short_table(RESULTS))
    else:
        print(Path(result["markdown"]).read_text(encoding="utf-8"))
    return 0


def cmd_run(args) -> int:
    dep = load_deployment(args.outputs)
    return run_one(dep, Aws(dep.region), args.label, SCENARIOS[args.scenario], args)


def cmd_suite(args) -> int:
    dep = load_deployment(args.outputs)
    aws = Aws(dep.region)
    names = args.only.split(",") if args.only else list(SUITE)
    for name in names:
        summary = run_dir(dep, name) / "summary.json"
        if summary.is_file() and json.loads(summary.read_text()).get("finished"):
            log(f"{name}: already finished, skipped")
            continue
        code = run_one(dep, aws, name, SCENARIOS[name], args)
        if code == 2:
            log("precheck failed: suite stopped")
            return code
        log(f"{name}: pausing {args.pause}s before the next scenario")
        time.sleep(args.pause)
    return cmd_report(args)


# -- one run --------------------------------------------------------------------------------------------
def run_one(dep: Deployment, aws: Aws, label: str, scenario, args) -> int:
    from . import cloudwatch, verify
    from .runner import DockerSampler, Faults, Publisher, Stats, percentile, publish_plan, security_probes

    out = run_dir(dep, label)
    if (out / "summary.json").is_file() and not args.force:
        raise BenchError(f"{out} already exists. Use another label, or --force to overwrite.")
    if out.exists():
        shutil.rmtree(out)  # --force: start clean, never mix files of an old run with the new one
    out.mkdir(parents=True, exist_ok=True)
    summary: Dict[str, Any] = {"label": label, "arch": dep.architecture, "scenario": scenario.name,
                               "purpose": scenario.purpose, "rate_target": scenario.rate, "duration_s": scenario.duration,
                               "prefix": dep.prefix, "spark_instance_id": dep.spark_instance_id,
                               "kafka_instance_id": dep.kafka_instance_id, "msk_cluster_name": dep.msk_cluster_name,
                               "instance_types": dep.instance_types, "finished": False}
    save(out / "scenario.json", scenario.__dict__)

    log(f"[{label}] precheck ({dep.architecture})")
    checked = pre.run(dep, aws)
    save(out / "precheck.json", checked)
    print(pre.format_checks(checked))
    if not checked["ok"]:
        save(out / "summary.json", {**summary, "error": "precheck failed"})
        return 2

    log(f"[{label}] Kafka end offsets before the run")
    before = verify.offsets(dep, aws)
    save(out / "offsets_before.json", before)

    # A fresh seed per attempt: S2 drops topic:event_id it has already seen, so a rerun with the
    # ids of an earlier attempt would look like lost events. The seed is saved to replay the plan.
    seed = seed_for(f"{label}@{time.time_ns()}")
    summary["seed"] = seed
    plan = build_plan(scenario, seed)
    log(f"[{label}] {len(plan)} messages over {scenario.duration}s at {scenario.rate} msg/s; expected {expected_counts(plan)}")
    stats = Stats()
    sampler = DockerSampler(dep, aws, every=args.sample_every)
    publisher = Publisher(dep.iot_endpoint, dep.cert_dir, dep.farms, stats, window=args.window, port=dep.iot_port)
    sampler.start()
    faults = Faults(scenario.fault, dep, aws, time.monotonic()) if scenario.fault else None
    if faults:
        faults.start()
    timing = publish_plan(plan, publisher, on_progress=lambda i, t: log(f"  sent {i}/{len(plan)} at {t:.0f}s"))
    unacked = publisher.close()
    ended = time.monotonic()
    probes: Optional[List[Any]] = None
    if scenario.security_probes and len(dep.farms) >= 2:
        probe = probe_message(seed, dep.farms[0], dep.farms[1])
        summary["security"] = security_probes(dep.iot_endpoint, dep.cert_dir, dep.farms, probe, port=dep.iot_port)
        probes = [probe]
        log(f"[{label}] security probes: {summary['security']}")
    stats.write_csv(out / "per_second.csv")

    latencies = stats.ack_latencies
    summary.update(timing)
    summary.update({
        "planned": len(plan), "published": len(plan) - timing["publish_failed"], "acked": len(publisher.acked),
        "unacked_after_drain": unacked, "reconnects": publisher.reconnects,
        "rate_achieved": round((len(plan) - timing["publish_failed"]) / timing["publish_seconds"], 2) if timing["publish_seconds"] else None,
        "ack_p50_ms": _ms(percentile(latencies, 50)), "ack_p95_ms": _ms(percentile(latencies, 95)),
        "ack_p99_ms": _ms(percentile(latencies, 99)), "ack_max_ms": _ms(max(latencies) if latencies else None),
    })
    save(out / "summary.json", summary)

    manifest = verify.build_manifest(label, plan, publisher.acked, timing["started_at"], probes)
    aws.put_json(dep.bucket, dep.s3_key(label, "manifest.json.gz"), manifest, compress=True)
    target = sum(1 for item in manifest["events"] if item["expect"] != "denied" and item["acked"])
    log(f"[{label}] waiting for the pipeline ({target} acknowledged events)")
    drain = verify.wait_for_pipeline(dep, aws, label, target, ended, scenario.drain_timeout, log=log)
    sampler.stop.set()
    if faults:
        faults.join(timeout=5)
        summary["faults"] = faults.log

    log(f"[{label}] full check")
    check = verify.remote_check(dep, aws, label, quick=False)
    errors = verify.iot_errors(dep, aws, datetime.fromisoformat(timing["started_at"]),
                               {item["id"] for item in manifest["events"]})
    evaluation = verify.evaluate(manifest, check, errors)
    after = verify.offsets(dep, aws)
    save(out / "offsets_after.json", after)
    kafka_messages = sum(after["totals"].values()) - sum(before["totals"].values())
    summary["kafka_messages"] = kafka_messages
    save(out / "verify.json", {"check": check, "iot_errors": errors, "evaluation": evaluation, "drain": drain,
                               "kafka_offsets_delta": {t: after["totals"][t] - before["totals"].get(t, 0) for t in after["totals"]}})
    sampler.write_csv(out / "docker_stats.csv")
    summary["containers_peak"] = sampler.peaks()

    wait = max(0, args.cloudwatch_delay - int(time.monotonic() - ended))
    log(f"[{label}] CloudWatch in {wait}s (metrics arrive late)")
    time.sleep(wait)
    end_time = datetime.now(timezone.utc)
    save(out / "cloudwatch.json", cloudwatch.fetch(dep, aws, datetime.fromisoformat(timing["started_at"]), end_time))

    summary["finished"] = True
    summary["passed"] = evaluation["passed"]
    save(out / "summary.json", summary)
    log(f"[{label}] {'PASSED' if evaluation['passed'] else 'FAILED'}: {json.dumps(evaluation)}")
    log(f"[{label}] Kafka messages {kafka_messages}, published {summary['published']}, acked {summary['acked']}")
    return 0 if evaluation["passed"] else 1


def _ms(seconds: Optional[float]) -> Optional[float]:
    return None if seconds is None else round(seconds * 1000, 1)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 -m cloudbench.bench", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--outputs", help="terraform output -json saved to a file (default: run terraform)")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("scenarios", help="list scenarios").set_defaults(func=cmd_scenarios)
    sub.add_parser("precheck", help="check the deployment").set_defaults(func=cmd_precheck)
    sub.add_parser("cost", help="hourly price of the stack").set_defaults(func=cmd_cost)
    report = sub.add_parser("report", help="table of finished runs")
    report.add_argument("--short", action="store_true", help="only pass/loss columns and cost (for a screenshot)")
    report.set_defaults(func=cmd_report)
    sub.add_parser("cwjson", help="CloudWatch console graph sources with one band per run").set_defaults(func=cmd_cwjson)

    def run_options(p):
        p.add_argument("--force", action="store_true", help="overwrite an existing result folder")
        p.add_argument("--window", type=int, default=50, help="QoS 1 messages in flight per gateway (default 50)")
        p.add_argument("--cloudwatch-delay", type=int, default=180, help="seconds after the run before reading CloudWatch")
        p.add_argument("--sample-every", type=int, default=30, help="seconds between docker stats samples")

    run = sub.add_parser("run", help="one scenario")
    run.add_argument("label")
    run.add_argument("--scenario", required=True, choices=sorted(SCENARIOS))
    run_options(run)
    run.set_defaults(func=cmd_run)
    suite = sub.add_parser("suite", help="all scenarios, label = scenario name")
    suite.add_argument("--only", help="comma-separated subset, e.g. smoke,steady")
    suite.add_argument("--pause", type=int, default=60, help="seconds between scenarios")
    run_options(suite)
    suite.set_defaults(func=cmd_suite)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except BenchError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())

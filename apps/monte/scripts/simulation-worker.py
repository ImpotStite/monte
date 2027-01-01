"""One offline replay or a public catalog. Only the local mock starts this worker."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent_plans
from monte.simulation_research import SimulationResearch

LIMIT = 8 * 1024 * 1024
BINARY = Path(os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY") or ROOT / "target/release/strategy_simulation")
MARKET = agent_plans.DEMO


@dataclass
class Plan:
    spec: dict
    review: SimulationResearch
    strategies: list[bytes]
    fees: tuple[float, ...] = ()

    def describe(self) -> dict:
        names = self.review.validate(self.spec)
        demo = not self.strategies
        info = dict(
            title=self.review.title.strip(), hypothesis=self.review.hypothesis.strip(), phase=self.review.phase,
            baseline=self.review.baseline, dataset=self.review.dataset, demo=demo,
            limitations=self.review.limitations, specHash=self.review.spec_fingerprint(self.spec),
            parameters=self.review.parameters, revision=self.review.revision,
            cutoff=str(self.review.training_end_ns) if self.review.training_end_ns is not None else None,
            start=str(self.spec["start_ns"]), end=str(self.spec["end_ns"]),
            cases=names or [self.review.title.strip()], instruments=self.spec["instruments"],
        )
        # Bind the button to the inputs that were previewed, including strategy
        # contents. Never send configs, local paths or commands to the page.
        digest = sha256(json.dumps([info, self.spec], sort_keys=True).encode())
        for data in self.strategies:
            digest.update(sha256(data).digest())
        available = demo or (BINARY.is_file() and os.access(BINARY, os.X_OK))
        return dict(info, id=digest.hexdigest(), available=available)


def demo_plan(output: Path) -> Plan:
    spec = dict(start_ns=1767225600000000000, end_ns=1767225660000000000,
                instruments=[MARKET], strategy_cases=[{"name": "Control"}, {"name": "Variant"}])
    review = SimulationResearch(
        output, "Does a lower fee improve net PnL for the same fills?",
        "Demo · Fee comparison", baseline="Control", dataset="Synthetic fills",
        parameters="Control pays 2 bps per fill. Variant pays 1 bp.",
        limitations="Synthetic example only. No recorded market data or live orders.",
    )
    return Plan(spec, review, [])


def agent_plan(work: Path, proposal: dict) -> Plan:
    instrument, values = agent_plans.validate(proposal)
    if instrument == MARKET:
        demo = demo_plan(work / "review")
        demo.spec["strategy_cases"] = [{"name": f"Fee {fee:g} bps"} for fee in values]
        review = SimulationResearch(
            work / "review", "How do fees affect net PnL for the same fills?",
            "Demo · Custom fees", baseline=demo.spec["strategy_cases"][0]["name"],
            dataset=demo.review.dataset, parameters="Each case applies its fee to all 24 fills.",
            limitations=demo.review.limitations,
        )
        return Plan(demo.spec, review, [], values)
    folder = agent_plans.prepare(work / "inputs", instrument, values)
    return local_plan(folder, work / "review", json.loads(read_small(folder / "research.json")))


def demo_summary(plan: Plan) -> dict:
    # Deterministic matched buys and sells. Each case sees the same fills.
    turnover = gross = 0
    for i in range(12):
        buy = 100 + i
        sell = buy + 1
        turnover += buy + sell
        gross += sell - buy
        time.sleep(0.5)
        print(f"fills {2 * (i + 1)}", file=sys.stderr, flush=True)
    stats = dict(num_fills=24, volume=24, pass_volume=24, aggr_volume=0,
                 num_submit_attempts=24, num_submit_rejects=0, min_position=0,
                 max_position=1, ending_position=0)
    return {"strategies": {
        name: dict(pnl=round(gross - turnover * fee / 10000, 6), instr_stats={MARKET: stats})
        for name, fee in zip((row["name"] for row in plan.spec["strategy_cases"]), plan.fees or (2, 1))
    }}


def read_small(path: Path) -> bytes:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > LIMIT:
        raise ValueError("Invalid input file")
    return path.read_bytes()


def local_plan(folder: Path, output: Path, notes: dict) -> Plan:
    spec = json.loads(read_small(folder / "simulation.json"))
    json.dumps(spec, allow_nan=False)
    if not isinstance(notes, dict) or set(notes) - {
        "title", "hypothesis", "phase", "baseline", "training_end_ns",
        "parameters", "revision", "dataset", "limitations",
    }:
        raise ValueError("Expected research inputs, not a completed review")
    if "training_end_ns" in notes:
        cutoff = notes["training_end_ns"]
        if not isinstance(cutoff, str) or not cutoff.isascii() or not cutoff.isdecimal():
            raise ValueError("Expected a decimal training cutoff")
        notes["training_end_ns"] = int(cutoff)
    review = SimulationResearch(output, **notes)
    review.validate(spec)
    if not all(isinstance(item, str) and item for item in spec["instruments"]):
        raise ValueError("Invalid instruments")
    if not Path(spec["market_data_root"]).is_dir():
        raise ValueError("Missing recorded data directory")
    if spec.get("strategy_cases") and "strategy_path" in spec:
        raise ValueError("Ambiguous strategy")
    # Discard every configured output. Run against private copies of the
    # strategy files and consume only the simulator's stdout summary.
    spec.pop("output", None)
    strategies = []
    total = 0
    for i, row in enumerate(spec.get("strategy_cases") or [spec]):
        row.pop("output", None)
        path = (folder / row["strategy_path"]).resolve(strict=True)
        if folder.resolve() not in path.parents or path.suffix != ".json":
            raise ValueError("Keep strategies in the plan folder")
        data = read_small(path)
        total += len(data)
        if total > LIMIT or not isinstance(json.loads(data), dict):
            raise ValueError("Invalid strategy inputs")
        strategies.append(data)
        row["strategy_path"] = f"case-{i}.json"
    return Plan(spec, review, strategies)


def plans(output: Path, warnings: list[str]):
    yield demo_plan(output)
    configured = os.environ.get("MONTE_SIMULATION_PLANS")
    if not configured:
        if not BINARY.is_file() or not os.access(BINARY, os.X_OK):
            return
        folder = ROOT / "tests/fixtures/simulations/kuru2_monusdc_20261204_multi_strategy"
        yield local_plan(folder, output, dict(
            title="Recorded example · Five cases", dataset="Repository fixture",
            hypothesis="How do the five cases compare over the same replay window?",
            baseline="edge_3",
        ))
        return
    root = Path(configured)
    try:
        folders = sorted(p for p in root.iterdir() if p.is_dir() and not p.name.startswith("."))
    except OSError:
        warnings.append("Cannot read the configured plans directory.")
        return
    if len(folders) > 32:
        warnings.append("Keep at most 32 plans in the configured directory.")
        return
    skipped = 0
    for folder in folders:
        try:
            if folder.is_symlink():
                raise ValueError("Expected a plan directory")
            yield local_plan(folder, output, json.loads(read_small(folder / "research.json")))
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError):
            skipped += 1
    if skipped:
        noun = "plan" if skipped == 1 else "plans"
        warnings.append(f"Skipped {skipped} invalid or incomplete {noun}. Check the inputs and recorded data.")


def replay(plan: Plan, work: Path) -> dict:
    if not plan.strategies:
        return demo_summary(plan)
    for i, data in enumerate(plan.strategies):
        (work / f"case-{i}.json").write_bytes(data)
    config = work / "simulation.json"
    config.write_text(json.dumps(plan.spec), encoding="utf-8")
    # The binary reads data roots relative to the repository, and strategy
    # files relative to the config. No control credentials are inherited.
    with (work / "summary").open("w+b") as result, (work / "log").open("w+b") as log:
        subprocess.run([str(BINARY.resolve()), "--config", str(config)], cwd=ROOT, env={},
                       stdin=subprocess.DEVNULL, stdout=result, stderr=log, check=True)
        log.seek(0)
        # Only the simulator's own warnings: other lines can hold local paths.
        for line in log.read(LIMIT).decode(errors="replace").splitlines():
            if line.startswith("MONTE_SIM_WARNING: "):
                print(line, file=sys.stderr, flush=True)
        if result.tell() > LIMIT:
            raise ValueError("Summary too large")
        result.seek(0)
        return json.load(result)


def main(action: str, proposal: dict | None = None) -> None:
    if action == "sources":
        print(json.dumps(agent_plans.sources()))
        return
    work = Path(tempfile.mkdtemp(prefix="monte-simulation-"))
    try:
        output = work / "review"
        catalog = {}
        warnings = []
        candidates = [agent_plan(work, proposal)] if proposal is not None else plans(output, warnings)
        for plan in candidates:
            info = plan.describe()
            if action == "preview" and proposal is not None:
                print(json.dumps(info))
                return
            catalog[info["id"]] = info
            if action == info["id"]:
                if not info["available"]:
                    sys.exit(5)
                print("running", file=sys.stderr, flush=True)
                result = replay(plan, work)
                print("publishing", file=sys.stderr, flush=True)
                plan.review.publish(plan.spec, result)
                print(json.dumps({p.name: p.read_bytes().decode() for p in output.iterdir()}))
                return
        if action != "catalog":
            sys.exit(3)
        print(json.dumps({"plans": list(catalog.values()), "warning": " ".join(warnings)}))
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        main(sys.argv[1], json.load(sys.stdin) if sys.argv[2:] == ["--proposal"] else None)
    except subprocess.CalledProcessError:
        sys.exit(4)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        sys.exit(2)

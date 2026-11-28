"""Generate raw trip files with a known set of defects.

Every call is deterministic for a given (seed, day). The returned manifest says how many
rows of each defect were injected, so tests and the README can check the pipeline against
a known answer instead of a number that was copied from its own output.
"""
from __future__ import annotations

import argparse
import csv
import random
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

COLUMNS = [
    "trip_id", "driver_id", "rider_id", "pickup_zone_id", "dropoff_zone_id",
    "pickup_ts", "dropoff_ts", "distance_km", "fare_amount", "tip_amount",
    "payment_type", "status", "updated_at",
]
TS_FMT = "%Y-%m-%d %H:%M:%S"
SEEDS_DIR = Path(__file__).resolve().parents[2] / "dbt" / "seeds"

# Defects that make a row unusable. The clean-up job must reject each one.
REJECTABLE = (
    "null_trip_id", "negative_fare", "bad_timestamp", "dropoff_before_pickup",
    "unknown_payment", "huge_distance",
)
# Defects the job repairs instead of rejecting.
REPAIRABLE = ("dup_exact", "dup_updated", "messy_payment")


@dataclass(frozen=True)
class Driver:
    driver_id: str
    shift_start_hour: int
    shift_hours: int
    home_zone_id: int


def load_drivers(path: Path | None = None) -> list[Driver]:
    path = path or SEEDS_DIR / "drivers.csv"
    with open(path, newline="") as fh:
        return [
            Driver(r["driver_id"], int(r["shift_start_hour"]), int(r["shift_hours"]),
                   int(r["home_zone_id"]))
            for r in csv.DictReader(fh)
        ]


def load_zones(path: Path | None = None) -> dict[int, float]:
    path = path or SEEDS_DIR / "zones.csv"
    with open(path, newline="") as fh:
        return {int(r["zone_id"]): float(r["surge_factor"]) for r in csv.DictReader(fh)}


def _fmt(ts: datetime) -> str:
    return ts.strftime(TS_FMT)


def clean_trips(day: date, seed: int, drivers: list[Driver], zones: dict[int, float]) -> list[dict]:
    """Well-formed trips for one day. Each driver's trips run back to back inside the shift."""
    rng = random.Random(f"{seed}:{day.isoformat()}")
    zone_ids = sorted(zones)
    rows: list[dict] = []
    for d in drivers:
        clock = datetime.combine(day, datetime.min.time()) + timedelta(hours=d.shift_start_hour)
        end = clock + timedelta(hours=d.shift_hours)
        zone = d.home_zone_id
        clock += timedelta(minutes=rng.randint(0, 25))
        n = 0
        while True:
            dropoff_zone = rng.choice(zone_ids)
            km = round(min(45.0, max(0.6, rng.lognormvariate(1.7, 0.7))), 2)
            minutes = max(4, int(km / rng.uniform(0.35, 0.8)))
            pickup, dropoff = clock, clock + timedelta(minutes=minutes, seconds=rng.randint(0, 59))
            if dropoff > end:
                break
            n += 1
            cancelled = rng.random() < 0.07
            if cancelled:
                dropoff = pickup + timedelta(minutes=2)
                fare = tip = 0.0
            else:
                fare = round((2.8 + 1.05 * km + 0.28 * minutes) * zones[zone], 2)
                tip = round(fare * rng.choice([0, 0, 0, 0.1, 0.15, 0.2]), 2)
            rows.append({
                "trip_id": f"{day:%Y%m%d}-{d.driver_id}-{n:03d}",
                "driver_id": d.driver_id,
                "rider_id": f"R{rng.randint(1, 4000):05d}",
                "pickup_zone_id": str(zone),
                "dropoff_zone_id": str(dropoff_zone),
                "pickup_ts": _fmt(pickup),
                "dropoff_ts": _fmt(dropoff),
                "distance_km": f"{km:.2f}",
                "fare_amount": f"{fare:.2f}",
                "tip_amount": f"{tip:.2f}",
                "payment_type": rng.choice(["card", "card", "card", "cash", "wallet"]),
                "status": "cancelled" if cancelled else "completed",
                "updated_at": _fmt(dropoff + timedelta(minutes=5)),
            })
            zone = dropoff_zone
            clock = dropoff + timedelta(minutes=rng.randint(1, 14))
    return rows


def _damage(row: dict, kind: str, rng: random.Random) -> dict:
    row = dict(row)
    if kind == "null_trip_id":
        row["trip_id"] = ""
    elif kind == "negative_fare":
        row["fare_amount"] = f"-{abs(float(row['fare_amount'])) + 3:.2f}"
    elif kind == "bad_timestamp":
        row[rng.choice(["pickup_ts", "dropoff_ts"])] = rng.choice(
            ["2026-13-45 99:00:00", "yesterday", "", "01/02/2026 10:00"])
    elif kind == "dropoff_before_pickup":
        row["dropoff_ts"] = (datetime.strptime(row["pickup_ts"], TS_FMT)
                             - timedelta(minutes=rng.randint(1, 30))).strftime(TS_FMT)
    elif kind == "unknown_payment":
        row["payment_type"] = rng.choice(["bitcoin", "voucher", "??"])
    elif kind == "huge_distance":
        row["distance_km"] = f"{rng.randint(900, 9000)}.00"
    elif kind == "messy_payment":
        row["payment_type"] = rng.choice([" Card", "CARD ", "Cash", "WALLET"])
    return row


def generate_day(day: date, seed: int = 42, defect_rate: float = 0.04,
                 drivers: list[Driver] | None = None,
                 zones: dict[int, float] | None = None) -> tuple[list[dict], Counter]:
    """Return (raw rows, manifest of injected defects) for one day."""
    drivers = drivers or load_drivers()
    zones = zones or load_zones()
    rows = clean_trips(day, seed, drivers, zones)
    rng = random.Random(f"defects:{seed}:{day.isoformat()}")
    manifest: Counter = Counter()
    kinds = list(REJECTABLE) + ["messy_payment"]
    out: list[dict] = []
    extra: list[dict] = []
    for row in rows:
        if rng.random() < defect_rate:
            kind = rng.choice(kinds)
            manifest[kind] += 1
            out.append(_damage(row, kind, rng))
            continue
        out.append(row)
        roll = rng.random()
        if roll < defect_rate / 2:
            manifest["dup_exact"] += 1
            extra.append(dict(row))
        elif roll < defect_rate:
            manifest["dup_updated"] += 1
            newer = dict(row)
            newer["tip_amount"] = f"{float(row['tip_amount']) + 1.0:.2f}"
            newer["updated_at"] = _fmt(datetime.strptime(row["updated_at"], TS_FMT)
                                       + timedelta(hours=2))
            extra.append(newer)
    all_rows = out + extra
    rng.shuffle(all_rows)
    manifest["rows"] = len(all_rows)
    return all_rows, manifest


def write_day(day: date, out_dir: Path, seed: int = 42, defect_rate: float = 0.04,
              fmt: str = "csv", parts: int = 2) -> Counter:
    """Write one day as `parts` files under out_dir/dt=YYYY-MM-DD/. Safe to re-run."""
    rows, manifest = generate_day(day, seed, defect_rate)
    target = Path(out_dir) / f"dt={day.isoformat()}"
    target.mkdir(parents=True, exist_ok=True)
    for old in target.glob("part-*"):
        old.unlink()
    size = -(-len(rows) // parts)
    for i in range(parts):
        chunk = rows[i * size:(i + 1) * size]
        if fmt == "csv":
            with open(target / f"part-{i}.csv", "w", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=COLUMNS, lineterminator="\n")
                w.writeheader()
                w.writerows(chunk)
        elif fmt == "parquet":
            import pyarrow as pa
            import pyarrow.parquet as pq
            table = pa.table({c: [r[c] for r in chunk] for c in COLUMNS})
            pq.write_table(table, target / f"part-{i}.parquet")
        else:
            raise ValueError(f"unknown format {fmt!r}")
    return manifest


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Write raw trip files with injected defects")
    p.add_argument("--out", default="data/raw")
    p.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    p.add_argument("--days", type=int, default=1)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--defect-rate", type=float, default=0.04)
    p.add_argument("--format", choices=["csv", "parquet"], default="csv")
    a = p.parse_args(argv)
    first = date.fromisoformat(a.start)
    total: Counter = Counter()
    for i in range(a.days):
        total += write_day(first + timedelta(days=i), Path(a.out), a.seed, a.defect_rate, a.format)
    print(dict(total))


if __name__ == "__main__":
    main()

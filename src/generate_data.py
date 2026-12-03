"""Reproducible synthetic retail data generator.

Orders use a streaming CSV writer (constant memory) so 1M rows are practical.
Faker supplies realistic customer profiles; all generated data is synthetic.
"""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

FIELDS = ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "status"]
STATUSES = ["completed", "completed", "completed", "cancelled", "returned"]


def generate_orders(output_path: str | Path, count: int = 1000, seed: int = 42,
                    customer_count: int = 5000) -> Path:
    if count < 1 or customer_count < 1:
        raise ValueError("count and customer_count must be positive")
    rng = random.Random(seed)
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        for i in range(1, count + 1):
            writer.writerow({
                "order_id": f"ORD{i:09d}",
                "customer_id": f"CUST{rng.randint(1, customer_count):06d}",
                "product_id": f"SKU{rng.randint(1, 250):04d}",
                "order_date": (date(2026, 1, 1) + timedelta(days=rng.randint(0, 89))).isoformat(),
                "quantity": rng.randint(1, 5),
                "unit_price": f"{rng.uniform(5, 500):.2f}",
                "status": rng.choice(STATUSES),
            })
    return path


def generate_customers(output_path: str | Path, count: int = 5000,
                       seed: int = 42, version: int = 1) -> Path:
    """Create Faker profiles; version=2 changes a known subset for SCD2 demos."""
    if count < 1 or version not in (1, 2):
        raise ValueError("count must be positive and version must be 1 or 2")
    from faker import Faker

    fake = Faker("en_US")
    fake.seed_instance(seed)
    rng = random.Random(seed)
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["customer_id", "customer_name", "city", "customer_tier"])
        for i in range(1, count + 1):
            tier = rng.choice(["bronze", "silver", "gold"])
            city = fake.city().replace("\r", " ").replace("\n", " ")
            name = fake.name().replace("\r", " ").replace("\n", " ")
            if version == 2 and i % 20 == 0:
                tier = "platinum"  # deliberate changes detectable by a dbt SCD2 snapshot
            writer.writerow([f"CUST{i:06d}", name, city, tier])
    return path


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", default="data/orders.csv")
    p.add_argument("--customers-output", default="data/customers.csv")
    p.add_argument("--count", type=int, default=1000)
    p.add_argument("--customer-count", type=int, default=5000)
    p.add_argument("--customer-version", type=int, choices=[1, 2], default=1)
    args = p.parse_args()
    print(generate_orders(args.output, args.count, customer_count=args.customer_count))
    print(generate_customers(args.customers_output, args.customer_count, version=args.customer_version))

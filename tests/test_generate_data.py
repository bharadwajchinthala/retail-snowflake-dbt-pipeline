import csv
import pytest
from src.generate_data import generate_orders


def test_rows_are_reproducible(tmp_path):
    a = generate_orders(tmp_path / "a.csv", count=12)
    b = generate_orders(tmp_path / "b.csv", count=12)
    assert a.read_bytes() == b.read_bytes()
    with a.open(newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 12
    assert len({row["order_id"] for row in rows}) == 12


def test_rejects_nonpositive_count(tmp_path):
    with pytest.raises(ValueError):
        generate_orders(tmp_path / "x.csv", count=0)


def test_faker_customers_are_deterministic_and_versioned(tmp_path):
    import csv
    from src.generate_data import generate_customers
    a = generate_customers(tmp_path / "a.csv", count=40, seed=17, version=1)
    b = generate_customers(tmp_path / "b.csv", count=40, seed=17, version=1)
    v2 = generate_customers(tmp_path / "v2.csv", count=40, seed=17, version=2)
    assert a.read_bytes() == b.read_bytes()
    with a.open(newline="") as file:
        before = list(csv.DictReader(file))
    with v2.open(newline="") as file:
        after = list(csv.DictReader(file))
    assert len(before) == len(after) == 40
    assert len(set(row["customer_id"] for row in before)) == 40
    assert [i for i, (x, y) in enumerate(zip(before, after), 1)
            if x != y] == [20, 40]
    assert after[19]["customer_tier"] == "platinum"

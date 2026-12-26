"""Focused checks for Chapter 1.1–1.2; not a benchmark or deployment test."""
import argparse
import csv
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
import os
import duckdb

ROOT = Path(__file__).resolve().parents[1]

def main(workdir):
    os.chdir(workdir)
    with duckdb.connect(':memory:') as con:
        plan = con.execute((ROOT / 'sql/01_execution.sql').read_text()).fetchall()
        if not any('group' in str(row).lower() and 'scan' in str(row).lower() for row in plan):
            raise RuntimeError(f'Expected scan/aggregation in plan: {plan}')
        print('EXPLAIN output:')
        for item in plan:
            print(item[1])
        observed = dict(con.execute("""
            SELECT store_id, SUM(quantity * unit_price - discount_amount)
            FROM sales_preview WHERE quantity >= 2 GROUP BY store_id
        """).fetchall())
        expected = defaultdict(Decimal)
        matched = 0
        with Path('data/raw/sales_lines.csv').open(newline='', encoding='utf-8') as stream:
            for row in csv.DictReader(stream):
                quantity = int(row['quantity'])
                if quantity >= 2:
                    matched += 1
                    expected[row['store_id']] += quantity * Decimal(row['unit_price']) - Decimal(row['discount_amount'])
        if observed != dict(expected):
            raise RuntimeError(f'Aggregate mismatch: {observed}, {dict(expected)}')
        assert con.execute('SELECT COUNT(*) FROM sales_preview WHERE quantity >= 2').fetchone() == (matched,)
        print('PASS: filtered count', matched, 'net sales by store', dict(sorted(observed.items())))

    # A new isolated database avoids older state or changing temp path after use.
    with duckdb.connect(':memory:') as con:
        settings = dict(con.execute((ROOT / 'sql/01_resource_budget.sql').read_text()).fetchall())
        print('Observed resource settings:', settings)
        assert settings['threads'] == '2'
        assert settings['temp_directory'].rstrip('/').endswith('data/tmp')
        assert settings['memory_limit'] == '488.2 MiB'
        assert settings['max_temp_directory_size'] == '953.6 MiB'
        # Verify an explicitly budgeted instance can execute a known small query.
        assert con.execute('SELECT SUM(i) FROM range(1, 4) AS t(i)').fetchone() == (6,)
        print('PASS: resource configuration accepted and query returned 6')

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path, default=ROOT)
    args = parser.parse_args()
    main(args.workdir)

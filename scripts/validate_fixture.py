"""Validate manifest hashes, keys, relationships, row counts and KPIs with DuckDB."""
import argparse
import hashlib
import json
from decimal import Decimal
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(directory):
    contract = json.loads((ROOT / 'fixtures/contracts/retail_v1.json').read_text())
    manifest = json.loads((directory / 'manifest.json').read_text())
    require(contract['contract_version'] == manifest['contract_version'], 'Contract version mismatch')
    expected_files = {f'{name}.csv' if name != 'inventory_movements' else 'inventory_movements.jsonl' for name in contract['tables']}
    require(set(manifest['files']) == expected_files, 'Manifest source list mismatch')
    require(set(manifest['row_counts']) == set(contract['tables']), 'Manifest row count keys mismatch')
    for name, metadata in manifest['files'].items():
        path = directory / name
        require(path.stat().st_size == metadata['bytes'], f'Byte count mismatch: {name}')
        with path.open('rb') as stream:
            require(hashlib.file_digest(stream, 'sha256').hexdigest() == metadata['sha256'],
                    f'Hash mismatch: {name}')

    with duckdb.connect(':memory:') as con:
        for name, definition in contract['tables'].items():
            cols = '{' + ','.join(f"'{field}':'{kind}'" for field, kind in definition['columns'].items()) + '}'
            if name == 'inventory_movements':
                path = directory / f'{name}.jsonl'
                source = f"read_json(?, format='newline_delimited', columns={cols})"
            else:
                path = directory / f'{name}.csv'
                source = f"read_csv(?, header=true, columns={cols}, nullstr='')"
            con.execute(f'CREATE TEMP TABLE {name} AS SELECT * FROM {source}', [str(path)])
            count = con.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
            require(count == manifest['row_counts'][name], f'Count mismatch: {name}')
            nonnull = [field for field in definition['columns'] if field not in definition['nullable']]
            nulls = ' OR '.join(f'{field} IS NULL' for field in nonnull)
            require(con.execute(f'SELECT count(*) FROM {name} WHERE {nulls}').fetchone()[0] == 0,
                    f'Missing required value in {name}')
            keys = ', '.join(definition['key'])
            duplicate_groups = con.execute(
                f'SELECT count(*) FROM (SELECT {keys} FROM {name} GROUP BY {keys} HAVING count(*) > 1)'
            ).fetchone()[0]
            require(duplicate_groups == 0, f'Duplicate business key in {name}')
        for name, definition in contract['tables'].items():
            for field, reference in definition.get('foreign_keys', {}).items():
                entity, column = reference.split('.')
                missing = con.execute(f'SELECT count(*) FROM {name} s LEFT JOIN {entity} d ON s.{field}=d.{column} WHERE s.{field} IS NOT NULL AND d.{column} IS NULL').fetchone()[0]
                require(missing == 0, f'Unmatched foreign key: {name}.{field}')
        require(con.execute("""
            SELECT count(*) FROM sales_lines
            WHERE quantity <= 0 OR unit_price < 0 OR discount_amount < 0
               OR discount_amount > quantity * unit_price OR currency <> 'USD'
               OR source_version < 1
        """).fetchone()[0] == 0, 'Invalid sales contract')
        require(con.execute("""
            SELECT count(*) FROM inventory_movements
            WHERE quantity_delta = 0 OR source_version < 1
        """).fetchone()[0] == 0, 'Invalid movement contract')
        gross, net, units, orders = con.execute("""
            SELECT SUM(quantity * unit_price),
                   SUM(quantity * unit_price - discount_amount),
                   SUM(quantity), COUNT(DISTINCT order_id)
            FROM sales_lines
        """).fetchone()
        stock = con.execute('SELECT SUM(quantity_delta) FROM inventory_movements').fetchone()[0]
        expected = manifest['expected']
        require(gross == Decimal(expected['gross_sales']), 'Gross sales mismatch')
        require(net == Decimal(expected['net_sales']), 'Net sales mismatch')
        require(units == expected['units_sold'], 'Units mismatch')
        require(orders == expected['order_count'], 'Order count mismatch')
        require(stock == expected['inventory_on_hand'], 'Inventory mismatch')
        require(con.execute('SELECT count(*) FROM sales_lines').fetchone()[0] == manifest['sales_line_count'], 'Requested sales scale mismatch')
    print(f"PASS: {manifest['sales_line_count']} sales lines, six source tables, hashes, keys, relationships and five KPIs reconciled")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=ROOT / 'data/raw')
    args = parser.parse_args()
    validate(args.input)

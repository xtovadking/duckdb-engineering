"""Check preface logical contract and illustrative KPI arithmetic; not a database acceptance test."""
from decimal import Decimal
from json import load
from pathlib import Path

root = Path(__file__).resolve().parents[1]
with (root / 'fixtures/contracts/retail_v1.json').open() as f:
    contract = load(f)
with (root / 'fixtures/expected.json').open() as f:
    case = load(f)['illustrative_case']

for name, table in contract['tables'].items():
    assert table['key'], name
    assert set(table['key']) <= set(table['columns']), name
    assert not set(table['key']) & set(table['nullable']), name
    for field, target in table.get('foreign_keys', {}).items():
        entity, column = target.split('.')
        assert field in table['columns']
        assert column in contract['tables'][entity]['columns']

rows = case['sales_lines']
assert len({(r['order_id'], r['line_number']) for r in rows}) == len(rows)
gross = sum((r['quantity'] * Decimal(r['unit_price']) for r in rows), Decimal('0'))
discount = sum((Decimal(r['discount_amount']) for r in rows), Decimal('0'))
observed = {'gross_sales': str(gross), 'net_sales': str(gross - discount),
            'units_sold': sum(r['quantity'] for r in rows),
            'order_count': len({r['order_id'] for r in rows}),
            'inventory_on_hand': sum(r['quantity_delta'] for r in case['inventory_movements'])}
assert observed == case['expected'], (observed, case['expected'])
print(f"PASS: {len(contract['tables'])} logical table contracts; illustrative KPI calculation {observed}")

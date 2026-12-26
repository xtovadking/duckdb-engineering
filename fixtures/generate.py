"""Generate deterministic synthetic retail source files and expected KPI manifest."""
import argparse
import csv
import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / 'fixtures/contracts/retail_v1.json').read_text())
BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def money(cents):
    return format(Decimal(cents).scaleb(-2), '.2f')


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write_csv(path, name, rows):
    fields = list(CONTRACT['tables'][name]['columns'])
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def generate(rows, seed, output):
    if rows <= 0:
        raise ValueError('rows must be positive')
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError(f'Output directory must be empty: {output}')

    rng = random.Random(seed)
    stamp = BASE_TIME.isoformat()
    revision = {'updated_at': stamp, 'source_version': 1}
    suppliers = [f'SUP{i:03}' for i in range(1, 6)]
    products = [f'P{i:03}' for i in range(1, 21)]
    stores = [f'S{i:02}' for i in range(1, 5)]
    customers = [f'C{i:04}' for i in range(1, 101)]

    write_csv(output / 'suppliers.csv', 'suppliers', (
        {'supplier_id': s, 'supplier_name': f'Supplier {s}', **revision}
        for s in suppliers))
    write_csv(output / 'products.csv', 'products', (
        {'product_id': p, 'product_name': f'Product {p}',
         'category': ('Home', 'Grocery', 'Electronics')[i % 3],
         'supplier_id': suppliers[i % len(suppliers)], **revision}
        for i, p in enumerate(products)))
    write_csv(output / 'stores.csv', 'stores', (
        {'store_id': s, 'store_name': f'Store {s}',
         'region': ('North', 'South', 'East', 'West')[i], **revision}
        for i, s in enumerate(stores)))
    write_csv(output / 'customers.csv', 'customers', (
        {'customer_id': c, 'customer_segment': ('Standard', 'Premium')[i % 2],
         **revision}
        for i, c in enumerate(customers)))

    gross_cents = net_cents = units = inventory_on_hand = 0
    movements = 0
    # An independent source representation of opening balances and fulfilled-stock
    # movements. Analytical queries must not subtract sales a second time.
    with (output / 'inventory_movements.jsonl').open('w', encoding='utf-8', newline='\n') as inv:
        def movement(product, store, time, kind, delta):
            nonlocal movements, inventory_on_hand
            movements += 1
            inventory_on_hand += delta
            event = {'movement_id': f'M{movements:010}', 'store_id': store,
                     'product_id': product, 'movement_at': time,
                     'movement_type': kind, 'quantity_delta': delta,
                     'updated_at': time, 'source_version': 1}
            inv.write(json.dumps(event, separators=(',', ':')) + '\n')

        for store in stores:
            for product in products:
                movement(product, store, (BASE_TIME - timedelta(days=1)).isoformat(),
                         'opening', 1000)

        balances = {(s, p): 1000 for s in stores for p in products}
        with (output / 'sales_lines.csv').open('w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(CONTRACT['tables']['sales_lines']['columns']),
                                    lineterminator='\n')
            writer.writeheader()
            for i in range(rows):
                order_index, line_index = divmod(i, 3)
                if line_index == 0:
                    store = rng.choice(stores)
                    customer = rng.choice(customers) if order_index % 10 else ''
                    sold_at = (BASE_TIME + timedelta(minutes=order_index)).isoformat()
                product = rng.choice(products)
                quantity = rng.randint(1, 5)
                price = rng.randint(500, 25000)
                discount = rng.randint(0, quantity * price // 10)
                writer.writerow({'order_id': f'O{order_index + 1:09}', 'line_number': line_index + 1,
                                 'product_id': product, 'store_id': store, 'customer_id': customer,
                                 'sold_at': sold_at, 'quantity': quantity,
                                 'unit_price': money(price), 'discount_amount': money(discount),
                                 'currency': 'USD', 'updated_at': sold_at, 'source_version': 1})
                key = (store, product)
                if balances[key] < quantity:
                    movement(product, store, sold_at, 'replenishment', 1000)
                    balances[key] += 1000
                movement(product, store, sold_at, 'sale', -quantity)
                balances[key] -= quantity
                gross_cents += quantity * price
                net_cents += quantity * price - discount
                units += quantity

    counts = {'sales_lines': rows, 'products': len(products), 'stores': len(stores),
              'customers': len(customers), 'suppliers': len(suppliers),
              'inventory_movements': movements}
    expected = {'gross_sales': money(gross_cents), 'net_sales': money(net_cents),
                'units_sold': units, 'order_count': (rows + 2) // 3,
                'inventory_on_hand': inventory_on_hand}
    files = {p.name: {'sha256': digest(p), 'bytes': p.stat().st_size}
             for p in sorted(output.iterdir()) if p.is_file()}
    manifest = {'contract_version': CONTRACT['contract_version'], 'seed': seed,
                'sales_line_count': rows, 'row_counts': counts,
                'expected': expected, 'files': files}
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
    print(f"Generated {rows} sales lines; manifest={output / 'manifest.json'}")
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows', type=int, default=100000)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--output', type=Path, default=ROOT / 'data/raw')
    args = parser.parse_args()
    generate(args.rows, args.seed, args.output)

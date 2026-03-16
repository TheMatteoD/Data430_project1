import csv
import json
import os
import random
import yaml

from generators import customers as customer_gen
from generators import orders as order_gen
from generators import products as product_gen

os.makedirs('./data/', exist_ok=True)

CUSTOMER_TYPES = ["Regular", "Premium", "VIP"]
BRANDS = ["Brand 1", "Brand 2", "Brand 3", "Brand 4", "Brand 5", "Brand 6", "Brand 7", "Brand 8"]
ORDER_STATUSES = ["Pending", "Shipped", "Delivered"]

def shape_customers(rows):
    return [
        {
            "customer_id":       row["customer_id"],
            "first_name":        row["first_name"],
            "last_name":         row["last_name"],
            "email":             row["email"],
            "phone":             row["phone"],
            "city":              row["city"],
            "registration_date": row["registration_date"],
            "customer_type":     random.choice(CUSTOMER_TYPES),
        }
        for row in rows
    ]


def shape_products(rows):
    return [
        {
            "product_id":     row["product_id"],
            "product_name":   row["product_name"],
            "category":       row["category"],
            "brand":          random.choice(BRANDS),
            "unit_price":     row["price"],
            "stock_quantity": row["stock_quantity"],
            "is_active":      random.choice([True, False]),
        }
        for row in rows
    ]


def shape_orders(rows):
    mapped = []
    for row in rows:
        discount_pct    = float(row.get("discount_pct", 0))
        unit_price      = float(row.get("unit_price", 0))
        quantity        = int(row.get("quantity", 1))
        discount_amount = round(unit_price * quantity * (discount_pct / 100), 2)

        mapped.append({
            "order_id":        row["sale_id"],
            "customer_id":     row["customer_id"],
            "order_date":      row["sale_date"],
            "order_status":    random.choice(ORDER_STATUSES),
            "payment_method":  row["payment_method"],
            "total_amount":    row["total_amount"],
            "discount_amount": discount_amount,
            "shipping_cost":   round(random.uniform(5.0, 25.0), 2),
        })
    return mapped

def write_all_formats(records, name):
    base = f"./data/{name}"

    with open(f"{base}.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    with open(f"{base}.json", "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    with open(f"{base}.yaml", "w", encoding="utf-8") as f:
        yaml.dump(records, f, default_flow_style=False, allow_unicode=True)

    print(f"  {name}: {len(records)} records → CSV, JSON, YAML")


if __name__ == "__main__":
    print("Generating data...")

    customers = shape_customers(customer_gen.generate_customers())
    write_all_formats(customers, "customers")

    products = shape_products(product_gen.generate_products())
    write_all_formats(products, "products")

    orders = shape_orders(order_gen.generate_daily_sales())
    write_all_formats(orders, "orders")

    print(f"\nDone. 9 files written to ./data/")

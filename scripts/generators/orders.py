import random
from faker import Faker

fake = Faker()

NUM_RECORDS = 1000

PAYMENT_METHODS = ["Credit Card", "Debit Card", "Cash", "PayPal", "Apple Pay"]
CHANNELS = ["Online", "In-Store", "Phone", "Mobile App"]




def generate_daily_sales():
    sales = []
    for i in range(1, NUM_RECORDS + 1):
        quantity = random.randint(1, 10)
        unit_price = round(random.uniform(5.0, 500.0), 2)
        discount = random.choice([0, 0, 0, 5, 10, 15, 20, 25])
        total = round(quantity * unit_price * (1 - discount / 100), 2)
        sales.append(
            {
                "sale_id": i,
                "sale_date": fake.date_between(
                    start_date="-1y", end_date="today"
                ).isoformat(),
                "customer_id": random.randint(1, 1000),
                "product_id": random.randint(1, 1000),
                "quantity": quantity,
                "unit_price": unit_price,
                "total_amount": total,
                "discount_pct": discount,
                "payment_method": random.choice(PAYMENT_METHODS),
                "channel": random.choice(CHANNELS),
                "region": fake.state_abbr(),
            }
        )
    return sales


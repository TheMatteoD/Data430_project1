import random
from faker import Faker

fake = Faker()

NUM_RECORDS = 1000

CATEGORIES = [
    "Electronics",
    "Clothing",
    "Home & Garden",
    "Sports",
    "Books",
    "Toys",
    "Food & Beverage",
    "Health & Beauty",
    "Automotive",
    "Office Supplies",
]




def generate_products():
    products = []
    for i in range(1, NUM_RECORDS + 1):
        price = round(random.uniform(5.0, 500.0), 2)
        cost = round(price * random.uniform(0.3, 0.7), 2)
        products.append(
            {
                "product_id": i,
                "product_name": fake.catch_phrase(),
                "category": random.choice(CATEGORIES),
                "price": price,
                "cost": cost,
                "sku": fake.bothify(text="???-#####").upper(),
                "weight_kg": round(random.uniform(0.1, 25.0), 2),
                "stock_quantity": random.randint(0, 500),
                "supplier_id": random.randint(1, 1000),
                "created_date": fake.date_between(
                    start_date="-2y", end_date="today"
                ).isoformat(),
            }
        )
    return products

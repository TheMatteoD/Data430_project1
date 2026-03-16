from faker import Faker

fake = Faker()

NUM_RECORDS = 1000



def generate_customers():
    customers = []
    for i in range(1, NUM_RECORDS + 1):
        customers.append(
            {
                "customer_id": i,
                "first_name": fake.first_name(),
                "last_name": fake.last_name(),
                "email": fake.unique.email(),
                "phone": fake.numerify("(###) ###-####"),
                "address": fake.street_address(),
                "city": fake.city(),
                "state": fake.state_abbr(),
                "zip_code": fake.zipcode(),
                "date_of_birth": fake.date_of_birth(
                    minimum_age=18, maximum_age=80
                ).isoformat(),
                "registration_date": fake.date_between(
                    start_date="-3y", end_date="today"
                ).isoformat(),
            }
        )
    return customers

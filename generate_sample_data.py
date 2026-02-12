"""
Generate sample customers/products/orders CSV files for a given execution date (ds_nodash).

Usage:
  python scripts/generate_sample_data.py 20260212 5000
"""
import sys, os, random
from datetime import datetime
import pandas as pd

def main():
    if len(sys.argv) < 2:
        print("Usage: python scripts/generate_sample_data.py <ds_nodash> [rows]")
        sys.exit(1)

    ds_nodash = sys.argv[1]
    rows = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
    ds = datetime.strptime(ds_nodash, "%Y%m%d").date().isoformat()

    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    raw_dir = os.path.join(base_dir, "data", "raw")
    os.makedirs(raw_dir, exist_ok=True)

    random.seed(42)

    first_names = ["Ganesh","Sushmitha","Priya","Arjun","Ananya","Rahul","Neha","Vikram","Kiran","Meera","Akhil","Divya"]
    last_names = ["Rao","Reddy","Sharma","Patel","Singh","Kumar","Iyer","Nair","Gupta","Das","Menon","Jain"]
    cities = ["Chicago","Austin","Seattle","Atlanta","Phoenix","Boston","Denver","Dallas","San Jose","Orlando"]
    states = ["IL","TX","WA","GA","AZ","MA","CO","TX","CA","FL"]

    def rand_email(fn, ln, i):
        dom = random.choice(["example.com","test.com","mail.com"])
        return f"{fn.lower()}.{ln.lower()}{i}@{dom}"

    customers = []
    start_customer_id = 100000
    for i in range(rows):
        fn = random.choice(first_names)
        ln = random.choice(last_names)
        cid = start_customer_id + i
        created_at = pd.Timestamp(ds) + pd.Timedelta(minutes=random.randint(0, 1439))
        customers.append({
            "customer_id": cid,
            "first_name": fn,
            "last_name": ln,
            "email": rand_email(fn, ln, cid),
            "phone": f"+1{random.randint(2000000000, 9999999999)}",
            "city": random.choice(cities),
            "state": random.choice(states),
            "created_at": created_at.isoformat()
        })
    df_customers = pd.DataFrame(customers)

    categories = ["Electronics","Apparel","Home","Beauty","Sports","Books","Toys","Grocery"]
    brands = ["Acme","Nimbus","Vertex","Orion","Pioneer","BlueSky","Nova","Horizon"]
    products = []
    start_product_id = 200000
    for i in range(rows):
        pid = start_product_id + i
        cat = random.choice(categories)
        brand = random.choice(brands)
        sku = f"{cat[:3].upper()}-{brand[:3].upper()}-{pid}"
        price = round(random.uniform(3.99, 399.99), 2)
        products.append({
            "product_id": pid,
            "sku": sku,
            "name": f"{brand} {cat} Item {i+1}",
            "category": cat,
            "price": price,
            "is_active": 1,
            "created_at": (pd.Timestamp(ds) - pd.Timedelta(days=random.randint(0, 180))).date().isoformat()
        })
    df_products = pd.DataFrame(products)

    order_statuses = ["PLACED","SHIPPED","DELIVERED","CANCELLED"]
    orders = []
    start_order_id = 300000
    for i in range(rows):
        oid = start_order_id + i
        customer_id = int(df_customers.sample(1, random_state=42+i)["customer_id"].iloc[0])
        product_id = int(df_products.sample(1, random_state=99+i)["product_id"].iloc[0])
        qty = random.randint(1, 5)
        unit_price = float(df_products.loc[df_products["product_id"] == product_id, "price"].iloc[0])
        status = random.choices(order_statuses, weights=[55,25,15,5], k=1)[0]
        ordered_at = pd.Timestamp(ds) + pd.Timedelta(minutes=random.randint(0, 1439))
        orders.append({
            "order_id": oid,
            "customer_id": customer_id,
            "product_id": product_id,
            "quantity": qty,
            "unit_price": unit_price,
            "total_amount": round(qty * unit_price, 2),
            "status": status,
            "ordered_at": ordered_at.isoformat()
        })
    df_orders = pd.DataFrame(orders)

    df_customers.to_csv(os.path.join(raw_dir, f"customers_{ds_nodash}.csv"), index=False)
    df_products.to_csv(os.path.join(raw_dir, f"products_{ds_nodash}.csv"), index=False)
    df_orders.to_csv(os.path.join(raw_dir, f"orders_{ds_nodash}.csv"), index=False)

    print("Generated:")
    print(f"  customers_{ds_nodash}.csv ({len(df_customers)})")
    print(f"  products_{ds_nodash}.csv ({len(df_products)})")
    print(f"  orders_{ds_nodash}.csv ({len(df_orders)})")

if __name__ == "__main__":
    main()

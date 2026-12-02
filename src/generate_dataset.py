"""Generates data/sales_data.csv: synthetic retail sales (INR), with a few deliberate data-quality problems."""
import csv, random
from datetime import date, timedelta

random.seed(2025)
PRODUCTS = {
    "Electronics": {"Laptop": 55000, "Smartphone": 22000, "Headphones": 2500, "Smart Watch": 8000, "Tablet": 28000},
    "Groceries": {"Basmati Rice 5kg": 650, "Cooking Oil 1L": 180, "Tea Powder 500g": 320, "Atta 10kg": 480, "Sugar 1kg": 48},
    "Clothing": {"Jeans": 1800, "T-Shirt": 700, "Jacket": 3500, "Sneakers": 2800, "Kurta": 1200},
    "Home & Kitchen": {"Mixer Grinder": 3200, "Air Fryer": 6500, "Cookware Set": 2400, "Vacuum Cleaner": 9000, "Water Bottle": 450},
    "Stationery": {"Notebook": 60, "Pen Pack": 120, "Backpack": 1500, "Calculator": 900, "Desk Lamp": 850},
}
STORES = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad", "Kolkata", "Pune"]
N = 20000

def qty_for(price):
    hi = 3 if price >= 20000 else 5 if price >= 5000 else 8 if price >= 1000 else 20
    return random.randint(1, hi)

rows = []
for i in range(N):
    cat = random.choice(list(PRODUCTS))
    prod = random.choice(list(PRODUCTS[cat]))
    price = round(PRODUCTS[cat][prod] * random.uniform(0.95, 1.05), 2)
    d = date(2025, 1, 1) + timedelta(days=random.randint(0, 364))
    rows.append([f"TXN{100001 + i}", prod, cat, random.choice(STORES), qty_for(price), price, d.isoformat()])

# (column index, replacement value, how many rows). One defect per row.
DEFECTS = [(1, "", 12), (2, "", 10), (3, "", 8), (4, "", 15), (5, "", 10), (6, "", 6),
           (4, "N/A", 8), (4, "-3", 7), (4, "0", 3), (5, "-499.00", 6), (5, "abc", 5), (6, "2025-13-45", 10)]
order = random.sample(range(N), sum(n for _, _, n in DEFECTS))
bad = set(order)
k = 0
for col, val, n in DEFECTS:
    for _ in range(n):
        rows[order[k]][col] = val
        k += 1

# 15 exact duplicate rows, copied from rows that are otherwise valid
good = [r for j, r in enumerate(rows) if j not in bad]
for r in random.sample(good, 15):
    rows.insert(random.randint(0, len(rows)), list(r))

with open("data/sales_data.csv", "w", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["TransactionID", "ProductName", "Category", "StoreLocation", "QuantitySold", "UnitPrice", "TransactionDate"])
    w.writerows(rows)
print(len(rows), "rows written")

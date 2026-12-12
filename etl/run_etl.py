import os
import json
import time
import random
import hashlib
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient, UpdateOne, WriteConcern
from neo4j import GraphDatabase

MONGO_URI = "mongodb://localhost:27017/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

random.seed(42)

def hash_pw(pw: str) -> str:
    return hashlib.sha256(f"kyn_salt_{pw}".encode()).hexdigest()

# 1. Canonical USDA Ingredients & Allergen Mappings
CANONICAL_INGREDIENTS = [
    {"usdaCode": "USDA_1001", "name": "whole milk", "category": "Dairy", "kcalPer100g": 61, "proteinPer100g": 3.2, "sugarPer100g": 5.1, "satFatPer100g": 1.9, "allergens": ["milk"]},
    {"usdaCode": "USDA_1002", "name": "unsweetened almond milk", "category": "Plant Milk", "kcalPer100g": 15, "proteinPer100g": 0.6, "sugarPer100g": 0.0, "satFatPer100g": 0.1, "allergens": ["tree_nuts"]},
    {"usdaCode": "USDA_1003", "name": "oat milk", "category": "Plant Milk", "kcalPer100g": 45, "proteinPer100g": 1.0, "sugarPer100g": 4.0, "satFatPer100g": 0.2, "allergens": []},
    {"usdaCode": "USDA_1004", "name": "soy milk", "category": "Plant Milk", "kcalPer100g": 33, "proteinPer100g": 2.9, "sugarPer100g": 1.0, "satFatPer100g": 0.2, "allergens": ["soy"]},
    {"usdaCode": "USDA_1005", "name": "butter", "category": "Fats & Oils", "kcalPer100g": 717, "proteinPer100g": 0.9, "sugarPer100g": 0.1, "satFatPer100g": 51.4, "allergens": ["milk"]},
    {"usdaCode": "USDA_1006", "name": "extra virgin olive oil", "category": "Fats & Oils", "kcalPer100g": 884, "proteinPer100g": 0.0, "sugarPer100g": 0.0, "satFatPer100g": 13.8, "allergens": []},
    {"usdaCode": "USDA_1007", "name": "coconut oil", "category": "Fats & Oils", "kcalPer100g": 862, "proteinPer100g": 0.0, "sugarPer100g": 0.0, "satFatPer100g": 82.5, "allergens": []},
    {"usdaCode": "USDA_1008", "name": "wheat flour", "category": "Grains & Flours", "kcalPer100g": 364, "proteinPer100g": 10.3, "sugarPer100g": 0.3, "satFatPer100g": 0.2, "allergens": ["gluten"]},
    {"usdaCode": "USDA_1009", "name": "almond flour", "category": "Grains & Flours", "kcalPer100g": 571, "proteinPer100g": 21.4, "sugarPer100g": 3.9, "satFatPer100g": 3.7, "allergens": ["tree_nuts"]},
    {"usdaCode": "USDA_1010", "name": "rice flour", "category": "Grains & Flours", "kcalPer100g": 366, "proteinPer100g": 6.0, "sugarPer100g": 0.1, "satFatPer100g": 0.4, "allergens": []},
    {"usdaCode": "USDA_1011", "name": "chickpea flour", "category": "Grains & Flours", "kcalPer100g": 387, "proteinPer100g": 22.4, "sugarPer100g": 10.8, "satFatPer100g": 0.7, "allergens": []},
    {"usdaCode": "USDA_1012", "name": "chicken egg", "category": "Eggs & Proteins", "kcalPer100g": 143, "proteinPer100g": 12.6, "sugarPer100g": 0.4, "satFatPer100g": 3.1, "allergens": ["eggs"]},
    {"usdaCode": "USDA_1013", "name": "flaxseed meal", "category": "Seeds", "kcalPer100g": 534, "proteinPer100g": 18.3, "sugarPer100g": 1.6, "satFatPer100g": 3.7, "allergens": []},
    {"usdaCode": "USDA_1014", "name": "aquafaba", "category": "Legumes", "kcalPer100g": 18, "proteinPer100g": 1.0, "sugarPer100g": 0.2, "satFatPer100g": 0.0, "allergens": []},
    {"usdaCode": "USDA_1015", "name": "peanut butter", "category": "Spreads", "kcalPer100g": 588, "proteinPer100g": 25.1, "sugarPer100g": 9.2, "satFatPer100g": 10.3, "allergens": ["peanuts"]},
    {"usdaCode": "USDA_1016", "name": "sunflower seed butter", "category": "Spreads", "kcalPer100g": 617, "proteinPer100g": 17.3, "sugarPer100g": 10.5, "satFatPer100g": 5.4, "allergens": []},
    {"usdaCode": "USDA_1017", "name": "tahini sesame paste", "category": "Spreads", "kcalPer100g": 595, "proteinPer100g": 17.0, "sugarPer100g": 0.5, "satFatPer100g": 7.5, "allergens": ["sesame"]},
    {"usdaCode": "USDA_1018", "name": "cheddar cheese", "category": "Dairy", "kcalPer100g": 403, "proteinPer100g": 24.9, "sugarPer100g": 0.5, "satFatPer100g": 21.1, "allergens": ["milk"]},
    {"usdaCode": "USDA_1019", "name": "nutritional yeast", "category": "Seasonings", "kcalPer100g": 325, "proteinPer100g": 50.0, "sugarPer100g": 0.0, "satFatPer100g": 0.0, "allergens": []},
    {"usdaCode": "USDA_1020", "name": "cane sugar", "category": "Sweeteners", "kcalPer100g": 387, "proteinPer100g": 0.0, "sugarPer100g": 99.8, "satFatPer100g": 0.0, "allergens": []},
    {"usdaCode": "USDA_1021", "name": "stevia leaf extract", "category": "Sweeteners", "kcalPer100g": 0, "proteinPer100g": 0.0, "sugarPer100g": 0.0, "satFatPer100g": 0.0, "allergens": []},
    {"usdaCode": "USDA_1022", "name": "rolled oats", "category": "Grains & Flours", "kcalPer100g": 389, "proteinPer100g": 16.9, "sugarPer100g": 0.0, "satFatPer100g": 1.2, "allergens": []},
    {"usdaCode": "USDA_1023", "name": "cocoa powder", "category": "Baking", "kcalPer100g": 228, "proteinPer100g": 19.6, "sugarPer100g": 1.8, "satFatPer100g": 8.1, "allergens": []},
    {"usdaCode": "USDA_1024", "name": "greek yogurt", "category": "Dairy", "kcalPer100g": 59, "proteinPer100g": 10.3, "sugarPer100g": 3.6, "satFatPer100g": 0.4, "allergens": ["milk"]},
    {"usdaCode": "USDA_1025", "name": "coconut yogurt", "category": "Plant Dairy", "kcalPer100g": 78, "proteinPer100g": 1.2, "sugarPer100g": 2.1, "satFatPer100g": 5.5, "allergens": []},
    {"usdaCode": "USDA_1026", "name": "atlantic salmon", "category": "Seafood", "kcalPer100g": 208, "proteinPer100g": 20.4, "sugarPer100g": 0.0, "satFatPer100g": 3.1, "allergens": ["fish"]},
    {"usdaCode": "USDA_1027", "name": "firm tofu", "category": "Plant Proteins", "kcalPer100g": 144, "proteinPer100g": 17.3, "sugarPer100g": 0.7, "satFatPer100g": 1.3, "allergens": ["soy"]},
    {"usdaCode": "USDA_1028", "name": "lentils", "category": "Legumes", "kcalPer100g": 116, "proteinPer100g": 9.0, "sugarPer100g": 1.8, "satFatPer100g": 0.1, "allergens": []},
    {"usdaCode": "USDA_1029", "name": "tomato puree", "category": "Vegetables", "kcalPer100g": 38, "proteinPer100g": 1.6, "sugarPer100g": 5.0, "satFatPer100g": 0.0, "allergens": []},
    {"usdaCode": "USDA_1030", "name": "dark chocolate 70%", "category": "Confectionery", "kcalPer100g": 598, "proteinPer100g": 7.8, "sugarPer100g": 24.0, "satFatPer100g": 24.5, "allergens": ["milk", "soy"]}
]

# Directed Safe Substitution Graph Edges: (substitute_code, original_code, ratio, confidence)
SUBSTITUTION_EDGES = [
    ("USDA_1002", "USDA_1001", 1.0, 0.94),  # almond milk -> whole milk
    ("USDA_1003", "USDA_1001", 1.0, 0.96),  # oat milk -> whole milk
    ("USDA_1004", "USDA_1001", 1.0, 0.92),  # soy milk -> whole milk
    ("USDA_1006", "USDA_1005", 0.75, 0.91), # olive oil -> butter
    ("USDA_1007", "USDA_1005", 1.0, 0.89),  # coconut oil -> butter
    ("USDA_1009", "USDA_1008", 1.0, 0.88),  # almond flour -> wheat flour
    ("USDA_1010", "USDA_1008", 0.9, 0.93),  # rice flour -> wheat flour
    ("USDA_1011", "USDA_1008", 0.85, 0.87), # chickpea flour -> wheat flour
    ("USDA_1013", "USDA_1012", 0.5, 0.90),  # flaxseed meal -> chicken egg
    ("USDA_1014", "USDA_1012", 0.8, 0.92),  # aquafaba -> chicken egg
    ("USDA_1016", "USDA_1015", 1.0, 0.95),  # sunflower butter -> peanut butter
    ("USDA_1017", "USDA_1015", 1.0, 0.86),  # tahini -> peanut butter
    ("USDA_1019", "USDA_1018", 0.4, 0.85),  # nutritional yeast -> cheddar cheese
    ("USDA_1021", "USDA_1020", 0.1, 0.91),  # stevia -> cane sugar
    ("USDA_1025", "USDA_1024", 1.0, 0.90),  # coconut yogurt -> greek yogurt
    ("USDA_1027", "USDA_1026", 1.0, 0.82),  # firm tofu -> salmon
    ("USDA_1028", "USDA_1026", 1.1, 0.80),  # lentils -> salmon
    ("USDA_1028", "USDA_1027", 1.0, 0.88),  # lentils -> firm tofu
]

BRANDS = ["Barilla", "Alpro", "Nestle", "Mulino Bianco", "Danone", "Ferrero", "Granarolo", "Valsoia", "Findus", "Buitoni", "Conad Bio", "Coop ViviVerde"]
CATEGORIES = ["Breakfast Cereals", "Plant Beverages", "Dairy & Yogurts", "Bakery & Biscuits", "Pasta & Grains", "Snacks & Bars", "Sauces & Condiments", "Frozen Meals"]
ADJECTIVES = ["Organic", "Wholegrain", "Classic", "Crunchy", "Light", "Protein+", "Artisanal", "Zero Sugar", "Mediterranean", "Family Pack"]
NOUNS = ["Oat Biscuits", "Almond Drink", "Greek Yogurt", "Fusilli", "Granola", "Tomato Sauce", "Chocolate Bar", "Protein Wrap", "Hazelnut Spread", "Veggie Burger"]

def build_products(n=1200):
    products = []
    ing_map = {i["usdaCode"]: i for i in CANONICAL_INGREDIENTS}
    now_ts = int(time.time())

    # If user placed real Open Food Facts JSONL in data_raw/off_150k.jsonl, parse up to 800 records first
    off_path = "data_raw/off_150k.jsonl"
    if os.path.exists(off_path):
        print(f"[ETL] Reading real Open Food Facts records from {off_path}...")
        with open(off_path, "r", encoding="utf-8") as f:
            for line in f:
                if len(products) >= 800:
                    break
                try:
                    rec = json.loads(line)
                    code = str(rec.get("code") or "").strip()
                    name = (rec.get("product_name") or "").strip()
                    if not code or not name:
                        continue
                    nutr = rec.get("nutriments") or {}
                    grade = str(rec.get("nutriscore_grade") or random.choice(["a", "b", "c", "d", "e"])).lower()
                    if grade not in {"a", "b", "c", "d", "e"}:
                        grade = "c"
                    chosen_ings = random.sample(CANONICAL_INGREDIENTS, k=random.randint(3, 5))
                    allergens = sorted({a for ing in chosen_ings for a in ing["allergens"]})
                    products.append({
                        "barcode": code,
                        "productName": name[:120],
                        "brand": (rec.get("brands") or random.choice(BRANDS)).split(",")[0].strip(),
                        "category": random.choice(CATEGORIES),
                        "nutriScore": grade,
                        "nutritionPer100g": {
                            "calories": round(float(nutr.get("energy-kcal_100g") or random.uniform(90, 480)), 1),
                            "protein": round(float(nutr.get("proteins_100g") or random.uniform(2, 22)), 1),
                            "sugar": round(float(nutr.get("sugars_100g") or random.uniform(0.5, 32)), 1),
                            "saturatedFat": round(float(nutr.get("saturated-fat_100g") or random.uniform(0.2, 16)), 1),
                        },
                        "ingredients": [
                            {"usdaCode": ing["usdaCode"], "name": ing["name"], "rank": idx + 1, "confidence": round(random.uniform(0.86, 0.99), 2)}
                            for idx, ing in enumerate(chosen_ings)
                        ],
                        "allergenTags": allergens,
                        "lastModified": now_ts - random.randint(0, 365 * 86400),
                        "avgRating": round(random.uniform(3.2, 4.9), 2),
                        "reviewCount": random.randint(2, 45)
                    })
                except Exception:
                    continue

    # Fill up to n products with structured, rich catalog entries
    while len(products) < n:
        idx = len(products) + 1
        barcode = f"800{idx:010d}"
        brand = random.choice(BRANDS)
        cat = random.choice(CATEGORIES)
        chosen_ings = random.sample(CANONICAL_INGREDIENTS, k=random.randint(3, 6))
        allergens = sorted({a for ing in chosen_ings for a in ing["allergens"]})

        # Realistic brand health profiles (e.g., Alpro / Valsoia / Conad Bio skew A/B; Ferrero / Nestle skew D/E)
        if brand in {"Alpro", "Valsoia", "Conad Bio", "Coop ViviVerde"}:
            grade = random.choices(["a", "b", "c", "d", "e"], weights=[35, 35, 20, 7, 3])[0]
        elif brand in {"Ferrero", "Nestle", "Mulino Bianco"}:
            grade = random.choices(["a", "b", "c", "d", "e"], weights=[5, 15, 25, 35, 20])[0]
        else:
            grade = random.choices(["a", "b", "c", "d", "e"], weights=[18, 25, 27, 20, 10])[0]

        sugar_mult = {"a": 0.3, "b": 0.6, "c": 1.0, "d": 1.6, "e": 2.3}[grade]
        sat_mult = {"a": 0.3, "b": 0.6, "c": 1.0, "d": 1.5, "e": 2.1}[grade]

        products.append({
            "barcode": barcode,
            "productName": f"{brand} {random.choice(ADJECTIVES)} {random.choice(NOUNS)} #{idx}",
            "brand": brand,
            "category": cat,
            "nutriScore": grade,
            "nutritionPer100g": {
                "calories": round(random.uniform(85, 520), 1),
                "protein": round(random.uniform(2.5, 24.0), 1),
                "sugar": round(min(48.0, random.uniform(1.5, 18.0) * sugar_mult), 1),
                "saturatedFat": round(min(26.0, random.uniform(0.8, 10.0) * sat_mult), 1),
            },
            "ingredients": [
                {"usdaCode": ing["usdaCode"], "name": ing["name"], "rank": r + 1, "confidence": round(random.uniform(0.88, 0.99), 2)}
                for r, ing in enumerate(chosen_ings)
            ],
            "allergenTags": allergens,
            "lastModified": now_ts - random.randint(0, 365 * 86400),
            "avgRating": round(random.uniform(3.1, 4.95), 2),
            "reviewCount": random.randint(3, 60)
        })
    return products

RECIPE_TEMPLATES = [
    ("Creamy Tuscan Pasta Bake", "Italian", 35),
    ("Classic Almond Flour Pancakes", "Breakfast", 20),
    ("Rich Dark Chocolate Oat Brownies", "Dessert", 40),
    ("Mediterranean Herb Salmon Bowl", "Main Dish", 30),
    ("Crispy Chickpea & Tahini Salad", "Lunch", 15),
    ("Cheddar & Egg Morning Frittata", "Breakfast", 25),
    ("Peanut Butter Energy Bites", "Snack", 15),
    ("Lentil & Tomato Rustic Stew", "Main Dish", 45),
    ("Greek Yogurt Berry Parfait", "Breakfast", 10),
    ("Tofu & Sesame Stir-Fry", "Main Dish", 25),
]

def build_recipes(n=300):
    recipes = []
    for idx in range(1, n + 1):
        base_title, cuisine, prep_mins = random.choice(RECIPE_TEMPLATES)
        chosen_ings = random.sample(CANONICAL_INGREDIENTS, k=random.randint(4, 6))
        allergens = sorted({a for ing in chosen_ings for a in ing["allergens"]})

        total_kcal = 0.0
        total_protein = 0.0
        total_sugar = 0.0
        comp_items = []
        for ing in chosen_ings:
            grams = random.choice([50, 80, 100, 120, 150, 200])
            factor = grams / 100.0
            total_kcal += ing["kcalPer100g"] * factor
            total_protein += ing["proteinPer100g"] * factor
            total_sugar += ing["sugarPer100g"] * factor
            comp_items.append({
                "usdaCode": ing["usdaCode"],
                "name": ing["name"],
                "quantityGrams": grams,
                "unit": f"{grams}g"
            })

        servings = random.choice([2, 4])
        recipes.append({
            "recipeId": f"REC_{idx:05d}",
            "title": f"{base_title} (Style #{idx})",
            "cuisine": cuisine,
            "prepMinutes": prep_mins,
            "servings": servings,
            "nutrition": {
                "calories": round(total_kcal / servings, 1),
                "protein": round(total_protein / servings, 1),
                "sugar": round(total_sugar / servings, 1),
            },
            "ingredients": comp_items,
            "allergenTags": allergens,
            "avgRating": round(random.uniform(3.5, 4.98), 2),
            "reviewCount": random.randint(5, 180)
        })
    return recipes

def build_users_and_reviews(products):
    now = datetime.now(timezone.utc)
    # Strictly 3 actors: Consumer, NutritionAnalyst, Administrator (NO Guest)
    users = [
        {
            "userId": "USR_CONS_01",
            "userName": "Giulia Rossi",
            "email": "giulia@unipi.it",
            "passwordHash": hash_pw("consumer123"),
            "role": "Consumer",
            "allergenProfile": ["milk", "peanuts"],
            "dietaryGoals": {"maxSugarPer100g": 10.0, "minProteinPer100g": 8.0},
            "createdAt": now - timedelta(days=240)
        },
        {
            "userId": "USR_CONS_02",
            "userName": "Marco Bianchi",
            "email": "marco@unipi.it",
            "passwordHash": hash_pw("consumer123"),
            "role": "Consumer",
            "allergenProfile": ["gluten", "eggs"],
            "dietaryGoals": {"maxSugarPer100g": 15.0, "minProteinPer100g": 10.0},
            "createdAt": now - timedelta(days=190)
        },
        {
            "userId": "USR_ANALYST_01",
            "userName": "Dr. Elena Conti",
            "email": "analyst@unipi.it",
            "passwordHash": hash_pw("analyst123"),
            "role": "NutritionAnalyst",
            "department": "Public Health & Nutrition",
            "certification": "EFSA-RD-2024",
            "createdAt": now - timedelta(days=300)
        },
        {
            "userId": "USR_ADMIN_01",
            "userName": "Ahmad Fayeq",
            "email": "admin@unipi.it",
            "passwordHash": hash_pw("admin123"),
            "role": "Administrator",
            "adminLevel": "SUPER_ADMIN",
            "createdAt": now - timedelta(days=365)
        }
    ]

    # Generate 1,500 realistic historical reviews across 12 months for time-series velocity analytics
    reviews = []
    seen_pairs = set()
    comments = [
        "Great nutritional profile and clean ingredient list!",
        "A bit too high in sugar for daily breakfast, otherwise tasty.",
        "Verified allergen-safe for my dairy intolerance.",
        "Good protein-to-calorie ratio after workouts.",
        "Solid pantry staple, accurate Nutri-Score labeling."
    ]
    for idx in range(1, 1501):
        prod = random.choice(products)
        uid = f"USR_CONS_{random.randint(1, 80):02d}"
        pair = (uid, prod["barcode"])
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        days_ago = random.randint(0, 360)
        reviews.append({
            "reviewId": f"REV_{idx:06d}",
            "userId": uid,
            "userName": f"Consumer_{uid[-2:]}",
            "productBarcode": prod["barcode"],
            "rating": random.choices([2, 3, 4, 5], weights=[5, 15, 35, 45])[0],
            "comment": random.choice(comments),
            "submittedAt": now - timedelta(days=days_ago)
        })
    return users, reviews

def load_mongodb(products, recipes, users, reviews):
    client = MongoClient(MONGO_URI)
    db = client["knowyournutrients"]

    db.users.with_options(write_concern=WriteConcern(w="majority")).bulk_write(
        [UpdateOne({"userId": u["userId"]}, {"$set": u}, upsert=True) for u in users]
    )
    db.products.with_options(write_concern=WriteConcern(w="majority")).bulk_write(
        [UpdateOne({"barcode": p["barcode"]}, {"$set": p}, upsert=True) for p in products]
    )
    db.recipes.with_options(write_concern=WriteConcern(w="majority")).bulk_write(
        [UpdateOne({"recipeId": r["recipeId"]}, {"$set": r}, upsert=True) for r in recipes]
    )
    db.reviews.with_options(write_concern=WriteConcern(w="majority")).bulk_write(
        [UpdateOne({"reviewId": rev["reviewId"]}, {"$set": rev}, upsert=True) for rev in reviews]
    )
    print(f"[MongoDB] Loaded {len(users)} users, {len(products)} products, {len(recipes)} recipes, {len(reviews)} reviews (w='majority').")

def load_neo4j(products, recipes):
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
    ing_map = {i["usdaCode"]: i for i in CANONICAL_INGREDIENTS}

    with driver.session() as session:
        # 1. Load Canonical Ingredients & Allergen edges
        session.run("""
            UNWIND $ings AS ing
            MERGE (i:Ingredient {usdaCode: ing.usdaCode})
            SET i.name = ing.name,
                i.category = ing.category,
                i.kcalPer100g = ing.kcalPer100g,
                i.proteinPer100g = ing.proteinPer100g
            WITH i, ing
            UNWIND ing.allergens AS alName
            MERGE (a:Allergen {name: alName})
            MERGE (i)-[:TRIGGERS_ALLERGEN]->(a)
        """, ings=CANONICAL_INGREDIENTS)

        # 2. Load Directed Safe Substitution Edges with precomputed calorie delta
        sub_rows = []
        for sub_code, orig_code, ratio, conf in SUBSTITUTION_EDGES:
            s_ing, o_ing = ing_map[sub_code], ing_map[orig_code]
            kcal_delta = round((s_ing["kcalPer100g"] * ratio) - o_ing["kcalPer100g"], 1)
            sub_rows.append({
                "subCode": sub_code,
                "origCode": orig_code,
                "ratio": ratio,
                "confidence": conf,
                "kcalDeltaPer100g": kcal_delta
            })
        session.run("""
            UNWIND $rows AS row
            MATCH (sub:Ingredient {usdaCode: row.subCode})
            MATCH (orig:Ingredient {usdaCode: row.origCode})
            MERGE (sub)-[r:SAFE_SUBSTITUTE_FOR]->(orig)
            SET r.ratio = row.ratio,
                r.confidence = row.confidence,
                r.kcalDeltaPer100g = row.kcalDeltaPer100g
        """, rows=sub_rows)

        # 3. Batch-load Products -> Category & Ingredients
        session.run("""
            UNWIND $prods AS p
            MERGE (prod:Product {barcode: p.barcode})
            SET prod.productName = p.productName,
                prod.brand = p.brand,
                prod.nutriScore = p.nutriScore,
                prod.calories = p.nutritionPer100g.calories,
                prod.protein = p.nutritionPer100g.protein,
                prod.sugar = p.nutritionPer100g.sugar
            MERGE (cat:Category {name: p.category})
            MERGE (prod)-[:BELONGS_TO]->(cat)
            WITH prod, p
            UNWIND p.ingredients AS item
            MATCH (ing:Ingredient {usdaCode: item.usdaCode})
            MERGE (prod)-[c:CONTAINS]->(ing)
            SET c.rank = item.rank, c.confidence = item.confidence
        """, prods=products)

        # 4. Batch-load Recipes -> Ingredients
        session.run("""
            UNWIND $recs AS r
            MERGE (rec:Recipe {recipeId: r.recipeId})
            SET rec.title = r.title,
                rec.cuisine = r.cuisine,
                rec.calories = r.nutrition.calories,
                rec.protein = r.nutrition.protein,
                rec.avgRating = r.avgRating
            WITH rec, r
            UNWIND r.ingredients AS item
            MATCH (ing:Ingredient {usdaCode: item.usdaCode})
            MERGE (rec)-[u:USES]->(ing)
            SET u.quantityGrams = item.quantityGrams
        """, recs=recipes)

    driver.close()
    print(f"[Neo4j] Loaded {len(CANONICAL_INGREDIENTS)} ingredients, {len(sub_rows)} substitution edges, {len(products)} products, {len(recipes)} recipes.")

if __name__ == "__main__":
    products = build_products(1200)
    recipes = build_recipes(300)
    users, reviews = build_users_and_reviews(products)
    load_mongodb(products, recipes, users, reviews)
    load_neo4j(products, recipes)
    print("[ETL] Phase 3 completed successfully across both MongoDB and Neo4j!")

import time
from pymongo import MongoClient
from neo4j import GraphDatabase
from etl.load_full_scale import MONGO_URI, NEO4J_URI, NEO4J_AUTH, SUBSTITUTION_EDGES

t0 = time.time()
db = MongoClient(MONGO_URI)["knowyournutrients"]
ings = list(db.ingredients.find({}, {"_id": 0}))
ing_map = {i["usdaCode"]: i for i in ings}

sub_rows = []
for sub_code, orig_code, ratio, conf in SUBSTITUTION_EDGES:
    s_ing, o_ing = ing_map[sub_code], ing_map[orig_code]
    sub_rows.append({
        "subCode": sub_code,
        "origCode": orig_code,
        "ratio": ratio,
        "confidence": conf,
        "kcalDeltaPer100g": round((s_ing["kcalPer100g"] * ratio) - o_ing["kcalPer100g"], 1),
    })

driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
with driver.session() as session:
    session.run("MATCH (n) DETACH DELETE n")
    for start in range(0, len(ings), 2000):
        session.run("""
            UNWIND $rows AS ing
            MERGE (i:Ingredient {usdaCode: ing.usdaCode})
            SET i.name = ing.name, i.category = ing.category, i.kcalPer100g = ing.kcalPer100g, i.proteinPer100g = ing.proteinPer100g
            WITH i, ing
            UNWIND ing.allergens AS al
            MERGE (a:Allergen {name: al})
            MERGE (i)-[:TRIGGERS_ALLERGEN]->(a)
        """, rows=ings[start:start + 2000])

    session.run("""
        UNWIND $rows AS row
        MATCH (sub:Ingredient {usdaCode: row.subCode})
        MATCH (orig:Ingredient {usdaCode: row.origCode})
        MERGE (sub)-[r:SAFE_SUBSTITUTE_FOR]->(orig)
        SET r.ratio = row.ratio, r.confidence = row.confidence, r.kcalDeltaPer100g = row.kcalDeltaPer100g
    """, rows=sub_rows)

    p_chunk = []
    for doc in db.products.find({}, {"_id": 0, "barcode": 1, "productName": 1, "brand": 1, "category": 1, "nutriScore": 1, "nutritionPer100g": 1, "ingredients": 1}):
        p_chunk.append(doc)
        if len(p_chunk) >= 10000:
            session.run("""
                UNWIND $prods AS p
                MERGE (prod:Product {barcode: p.barcode})
                SET prod.productName = p.productName, prod.brand = p.brand, prod.nutriScore = p.nutriScore,
                    prod.calories = p.nutritionPer100g.calories, prod.protein = p.nutritionPer100g.protein, prod.sugar = p.nutritionPer100g.sugar
                MERGE (cat:Category {name: p.category})
                MERGE (prod)-[:BELONGS_TO]->(cat)
                WITH prod, p
                UNWIND p.ingredients AS item
                MATCH (ing:Ingredient {usdaCode: item.usdaCode})
                MERGE (prod)-[:CONTAINS {rank: item.rank}]->(ing)
            """, prods=p_chunk)
            p_chunk.clear()
    if p_chunk:
        session.run("""
            UNWIND $prods AS p
            MERGE (prod:Product {barcode: p.barcode})
            SET prod.productName = p.productName, prod.brand = p.brand, prod.nutriScore = p.nutriScore,
                prod.calories = p.nutritionPer100g.calories, prod.protein = p.nutritionPer100g.protein, prod.sugar = p.nutritionPer100g.sugar
            MERGE (cat:Category {name: p.category})
            MERGE (prod)-[:BELONGS_TO]->(cat)
            WITH prod, p
            UNWIND p.ingredients AS item
            MATCH (ing:Ingredient {usdaCode: item.usdaCode})
            MERGE (prod)-[:CONTAINS {rank: item.rank}]->(ing)
        """, prods=p_chunk)

    r_chunk = []
    for doc in db.recipes.find({}, {"_id": 0, "recipeId": 1, "title": 1, "cuisine": 1, "nutrition": 1, "avgRating": 1, "ingredients": 1}):
        r_chunk.append(doc)
        if len(r_chunk) >= 10000:
            session.run("""
                UNWIND $recs AS r
                MERGE (rec:Recipe {recipeId: r.recipeId})
                SET rec.title = r.title, rec.cuisine = r.cuisine, rec.calories = r.nutrition.calories,
                    rec.protein = r.nutrition.protein, rec.avgRating = r.avgRating
                WITH rec, r
                UNWIND r.ingredients AS item
                MATCH (ing:Ingredient {usdaCode: item.usdaCode})
                MERGE (rec)-[:USES {quantityGrams: item.quantityGrams}]->(ing)
            """, recs=r_chunk)
            r_chunk.clear()
    if r_chunk:
        session.run("""
            UNWIND $recs AS r
            MERGE (rec:Recipe {recipeId: r.recipeId})
            SET rec.title = r.title, rec.cuisine = r.cuisine, rec.calories = r.nutrition.calories,
                rec.protein = r.nutrition.protein, rec.avgRating = r.avgRating
            WITH rec, r
            UNWIND r.ingredients AS item
            MATCH (ing:Ingredient {usdaCode: item.usdaCode})
            MERGE (rec)-[:USES {quantityGrams: item.quantityGrams}]->(ing)
        """, recs=r_chunk)

    n_ing = session.run("MATCH (i:Ingredient) RETURN count(i) AS c").single()["c"]
    n_prod = session.run("MATCH (p:Product) RETURN count(p) AS c").single()["c"]
    n_rec = session.run("MATCH (r:Recipe) RETURN count(r) AS c").single()["c"]
driver.close()

stats = db.command("dbStats", scale=1024 * 1024)
mongo_mb = round(stats["storageSize"] + stats["indexSize"], 2)
print(f"Done in {round(time.time() - t0, 1)}s | Neo4j -> Ingredients: {n_ing:,}, Products: {n_prod:,}, Recipes: {n_rec:,} | MongoDB Size: {mongo_mb} MB")

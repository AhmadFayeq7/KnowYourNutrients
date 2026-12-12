from pymongo import MongoClient
from neo4j import GraphDatabase

# Route heavy read-only analytics to SECONDARY replica node (mongo2:27018)
MONGO_SECONDARY_URI = "mongodb://localhost:27018/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

def get_secondary_db():
    return MongoClient(MONGO_SECONDARY_URI)["knowyournutrients"]

def get_neo4j_driver():
    return GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

# ---------------------------------------------------------
# PHASE 4: 4 NON-TRIVIAL MONGODB MULTI-STAGE AGGREGATIONS
# ---------------------------------------------------------

def agg_brand_nutritional_benchmark(min_products: int = 5):
    """Aggregation 1: Multi-stage Brand & Category Nutritional Benchmark with $setWindowFields ranking."""
    db = get_secondary_db()
    pipeline = [
        {"$match": {"nutriScore": {"$in": ["a", "b", "c", "d", "e"]}}},
        {"$addFields": {
            "isHealthy": {"$cond": [{"$in": ["$nutriScore", ["a", "b"]]}, 1, 0]},
            "nutriNumeric": {
                "$switch": {
                    "branches": [
                        {"case": {"$eq": ["$nutriScore", "a"]}, "then": 5},
                        {"case": {"$eq": ["$nutriScore", "b"]}, "then": 4},
                        {"case": {"$eq": ["$nutriScore", "c"]}, "then": 3},
                        {"case": {"$eq": ["$nutriScore", "d"]}, "then": 2},
                    ],
                    "default": 1
                }
            }
        }},
        {"$group": {
            "_id": {"category": "$category", "brand": "$brand"},
            "productCount": {"$sum": 1},
            "healthyCount": {"$sum": "$isHealthy"},
            "avgNutriPoints": {"$avg": "$nutriNumeric"},
            "avgSugar100g": {"$avg": "$nutritionPer100g.sugar"},
            "avgProtein100g": {"$avg": "$nutritionPer100g.protein"},
            "avgRating": {"$avg": "$avgRating"}
        }},
        {"$match": {"productCount": {"$gte": min_products}}},
        {"$project": {
            "_id": 0,
            "category": "$_id.category",
            "brand": "$_id.brand",
            "productCount": 1,
            "healthySharePct": {"$round": [{"$multiply": [{"$divide": ["$healthyCount", "$productCount"]}, 100]}, 1]},
            "avgNutriPoints": {"$round": ["$avgNutriPoints", 2]},
            "avgSugar100g": {"$round": ["$avgSugar100g", 1]},
            "avgProtein100g": {"$round": ["$avgProtein100g", 1]},
            "avgRating": {"$round": ["$avgRating", 2]}
        }},
        {"$setWindowFields": {
            "partitionBy": "$category",
            "sortBy": {"avgNutriPoints": -1},
            "output": {"categoryRank": {"$denseRank": {}}}
        }},
        {"$match": {"categoryRank": {"$lte": 3}}},
        {"$sort": {"category": 1, "categoryRank": 1}}
    ]
    return list(db.products.aggregate(pipeline))

def agg_allergen_risk_matrix():
    """Aggregation 2: Allergen Co-Occurrence & High-Sugar Exposure Matrix."""
    db = get_secondary_db()
    pipeline = [
        {"$match": {"allergenTags.0": {"$exists": True}}},
        {"$unwind": "$allergenTags"},
        {"$group": {
            "_id": "$allergenTags",
            "affectedProducts": {"$sum": 1},
            "avgCalories": {"$avg": "$nutritionPer100g.calories"},
            "avgSugar": {"$avg": "$nutritionPer100g.sugar"},
            "highSugarProducts": {
                "$sum": {"$cond": [{"$gt": ["$nutritionPer100g.sugar", 15.0]}, 1, 0]}
            },
            "topCategories": {"$addToSet": "$category"}
        }},
        {"$project": {
            "_id": 0,
            "allergen": "$_id",
            "affectedProducts": 1,
            "avgCalories": {"$round": ["$avgCalories", 1]},
            "avgSugar": {"$round": ["$avgSugar", 1]},
            "highSugarPct": {"$round": [{"$multiply": [{"$divide": ["$highSugarProducts", "$affectedProducts"]}, 100]}, 1]},
            "categorySpread": {"$size": "$topCategories"}
        }},
        {"$sort": {"affectedProducts": -1}}
    ]
    return list(db.products.aggregate(pipeline))

def agg_monthly_review_velocity():
    """Aggregation 3: Time-Series Review Velocity joined with Product Nutri-Score via $lookup."""
    db = get_secondary_db()
    pipeline = [
        {"$lookup": {
            "from": "products",
            "localField": "productBarcode",
            "foreignField": "barcode",
            "as": "prod"
        }},
        {"$unwind": "$prod"},
        {"$group": {
            "_id": {
                "month": {"$dateToString": {"format": "%Y-%m", "date": "$submittedAt"}},
                "nutriScore": "$prod.nutriScore"
            },
            "reviewCount": {"$sum": 1},
            "avgRating": {"$avg": "$rating"}
        }},
        {"$group": {
            "_id": "$_id.month",
            "totalReviews": {"$sum": "$reviewCount"},
            "overallAvgRating": {"$avg": "$avgRating"},
            "byNutriScore": {
                "$push": {
                    "grade": "$_id.nutriScore",
                    "count": "$reviewCount",
                    "avgRating": {"$round": ["$avgRating", 2]}
                }
            }
        }},
        {"$project": {
            "_id": 0,
            "month": "$_id",
            "totalReviews": 1,
            "overallAvgRating": {"$round": ["$overallAvgRating", 2]},
            "byNutriScore": 1
        }},
        {"$sort": {"month": -1}},
        {"$limit": 6}
    ]
    return list(db.reviews.aggregate(pipeline))

def agg_recipe_protein_density():
    """Aggregation 4: Recipe Protein-to-Calorie Efficiency & Nutritional Tier Bucketing."""
    db = get_secondary_db()
    pipeline = [
        {"$match": {"nutrition.calories": {"$gt": 0}}},
        {"$addFields": {
            "proteinPer100Kcal": {
                "$round": [{"$multiply": [{"$divide": ["$nutrition.protein", "$nutrition.calories"]}, 100]}, 2]
            }
        }},
        {"$addFields": {
            "macroTier": {
                "$switch": {
                    "branches": [
                        {"case": {"$gte": ["$proteinPer100Kcal", 7.0]}, "then": "High-Protein Lean"},
                        {"case": {"$gte": ["$proteinPer100Kcal", 4.0]}, "then": "Balanced Macro"},
                    ],
                    "default": "Carb/Fat Dominant"
                }
            }
        }},
        {"$group": {
            "_id": {"cuisine": "$cuisine", "macroTier": "$macroTier"},
            "recipeCount": {"$sum": 1},
            "avgCalories": {"$avg": "$nutrition.calories"},
            "avgProtein": {"$avg": "$nutrition.protein"},
            "avgEfficiency": {"$avg": "$proteinPer100Kcal"},
            "avgRating": {"$avg": "$avgRating"}
        }},
        {"$project": {
            "_id": 0,
            "cuisine": "$_id.cuisine",
            "macroTier": "$_id.macroTier",
            "recipeCount": 1,
            "avgCalories": {"$round": ["$avgCalories", 1]},
            "avgProtein": {"$round": ["$avgProtein", 1]},
            "avgEfficiency": {"$round": ["$avgEfficiency", 2]},
            "avgRating": {"$round": ["$avgRating", 2]}
        }},
        {"$sort": {"cuisine": 1, "avgEfficiency": -1}}
    ]
    return list(db.recipes.aggregate(pipeline))

# ---------------------------------------------------------
# PHASE 5: COMPLEX MULTI-HOP NEO4J GRAPH QUERIES
# ---------------------------------------------------------

def graph_safe_product_swaps(barcode: str, excluded_allergens: list[str], limit: int = 5):
    """Multi-Hop Query 1: 3-Hop Category + Ingredient Jaccard Similarity + Allergen Exclusion."""
    driver = get_neo4j_driver()
    cypher = """
    MATCH (target:Product {barcode: $barcode})-[:BELONGS_TO]->(cat:Category)<-[:BELONGS_TO]-(alt:Product)
    WHERE alt.barcode <> target.barcode
      AND alt.nutriScore <= target.nutriScore
      AND NOT EXISTS {
          MATCH (alt)-[:CONTAINS]->(:Ingredient)-[:TRIGGERS_ALLERGEN]->(a:Allergen)
          WHERE a.name IN $excludedAllergens
      }
    OPTIONAL MATCH (target)-[:CONTAINS]->(shared:Ingredient)<-[:CONTAINS]-(alt)
    WITH target, alt, count(DISTINCT shared) AS sharedCount
    MATCH (target)-[:CONTAINS]->(tIng:Ingredient)
    WITH target, alt, sharedCount, count(DISTINCT tIng) AS targetIngCount
    MATCH (alt)-[:CONTAINS]->(aIng:Ingredient)
    WITH target, alt, sharedCount, targetIngCount, count(DISTINCT aIng) AS altIngCount
    WITH alt,
         round(toFloat(sharedCount) / (targetIngCount + altIngCount - sharedCount), 3) AS jaccardSimilarity,
         round(target.sugar - alt.sugar, 1) AS sugarSavedPer100g
    RETURN alt.barcode AS barcode,
           alt.productName AS productName,
           alt.brand AS brand,
           alt.nutriScore AS nutriScore,
           alt.sugar AS sugarPer100g,
           sugarSavedPer100g,
           jaccardSimilarity
    ORDER BY alt.nutriScore ASC, jaccardSimilarity DESC, sugarSavedPer100g DESC
    LIMIT $limit
    """
    with driver.session() as session:
        rows = [dict(r) for r in session.run(cypher, barcode=barcode, excludedAllergens=excluded_allergens, limit=limit)]
    driver.close()
    return rows

def graph_recipe_allergen_adaptation(recipe_id: str, excluded_allergens: list[str]):
    """Multi-Hop Query 2: Recipe -> Unsafe Ingredient <-[SAFE_SUBSTITUTE_FOR*1..2]- Safe Substitute."""
    driver = get_neo4j_driver()
    cypher = """
    MATCH (r:Recipe {recipeId: $recipeId})-[u:USES]->(unsafe:Ingredient)-[:TRIGGERS_ALLERGEN]->(a:Allergen)
    WHERE a.name IN $excludedAllergens
    MATCH path = (safe:Ingredient)-[rels:SAFE_SUBSTITUTE_FOR*1..2]->(unsafe)
    WHERE NOT EXISTS {
        MATCH (safe)-[:TRIGGERS_ALLERGEN]->(bad:Allergen)
        WHERE bad.name IN $excludedAllergens
    }
    WITH unsafe, a, safe, u.quantityGrams AS origGrams,
         reduce(acc = 1.0, rel IN rels | acc * rel.ratio) AS totalRatio,
         reduce(conf = 1.0, rel IN rels | conf * rel.confidence) AS pathConfidence,
         length(path) AS hops
    RETURN unsafe.name AS replaceIngredient,
           a.name AS triggeredAllergen,
           safe.name AS safeSubstitute,
           safe.usdaCode AS substituteUsdaCode,
           round(origGrams * totalRatio, 1) AS recommendedGrams,
           round((safe.kcalPer100g * origGrams * totalRatio / 100.0) - (unsafe.kcalPer100g * origGrams / 100.0), 1) AS calorieDelta,
           round(pathConfidence, 3) AS confidence,
           hops
    ORDER BY confidence DESC, hops ASC
    """
    with driver.session() as session:
        rows = [dict(r) for r in session.run(cypher, recipeId=recipe_id, excludedAllergens=excluded_allergens)]
    driver.close()
    return rows

def graph_ingredient_cooccurrence_hubs(limit: int = 8):
    """Multi-Hop Query 3: 2-Hop Recipe Co-Occurrence & Substitution Hub Centrality."""
    driver = get_neo4j_driver()
    cypher = """
    MATCH (i1:Ingredient)<-[:USES]-(r:Recipe)-[:USES]->(i2:Ingredient)
    WHERE i1.usdaCode < i2.usdaCode
    WITH i1, i2, count(DISTINCT r) AS sharedRecipes
    OPTIONAL MATCH (sub:Ingredient)-[:SAFE_SUBSTITUTE_FOR]->(i1)
    WITH i1, i2, sharedRecipes, count(DISTINCT sub) AS i1Substitutes
    RETURN i1.name AS ingredientA,
           i2.name AS ingredientB,
           sharedRecipes,
           i1Substitutes AS ingredientASubstituteOptions
    ORDER BY sharedRecipes DESC, i1Substitutes DESC
    LIMIT $limit
    """
    with driver.session() as session:
        rows = [dict(r) for r in session.run(cypher, limit=limit)]
    driver.close()
    return rows

if __name__ == "__main__":
    print("1. Brand Benchmark (Top 3):", agg_brand_nutritional_benchmark()[:3])
    print("2. Allergen Risk Matrix (Top 3):", agg_allergen_risk_matrix()[:3])
    print("3. Monthly Review Velocity (Top 2):", agg_monthly_review_velocity()[:2])
    print("4. Recipe Protein Density (Top 3):", agg_recipe_protein_density()[:3])
    print("5. Neo4j Co-Occurrence Hubs (Top 3):", graph_ingredient_cooccurrence_hubs(3))

from pymongo import MongoClient, ASCENDING, DESCENDING, TEXT
from neo4j import GraphDatabase

MONGO_URI = "mongodb://localhost:27017/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

def init_mongodb():
    client = MongoClient(MONGO_URI)
    db = client["knowyournutrients"]

    # 1. Users collection
    db.users.create_index([("email", ASCENDING)], unique=True)
    db.users.create_index([("role", ASCENDING)])

    # 2. Products collection (Open Food Facts + enriched USDA canonicals)
    db.products.create_index([("barcode", ASCENDING)], unique=True)
    db.products.create_index([("category", ASCENDING), ("nutriScore", ASCENDING)])
    db.products.create_index([("brand", ASCENDING), ("category", ASCENDING)])
    db.products.create_index([("allergenTags", ASCENDING)])
    db.products.create_index([("lastModified", DESCENDING)])
    db.products.create_index([("productName", TEXT), ("brand", TEXT)])

    # 3. Recipes collection (Food.com + enriched USDA macros & allergens)
    db.recipes.create_index([("recipeId", ASCENDING)], unique=True)
    db.recipes.create_index([("allergenTags", ASCENDING), ("nutrition.calories", ASCENDING)])
    db.recipes.create_index([("avgRating", DESCENDING)])
    db.recipes.create_index([("title", TEXT)])

    # 4. Reviews collection (Consumer operational CRUD + Analyst time-series)
    db.reviews.create_index([("productBarcode", ASCENDING), ("submittedAt", DESCENDING)])
    db.reviews.create_index([("userId", ASCENDING), ("productBarcode", ASCENDING)], unique=True)
    db.reviews.create_index([("submittedAt", DESCENDING)])

    print("[MongoDB] All collections and indexes created successfully.")

def init_neo4j():
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
    constraints = [
        "CREATE CONSTRAINT product_barcode IF NOT EXISTS FOR (p:Product) REQUIRE p.barcode IS UNIQUE",
        "CREATE CONSTRAINT recipe_id IF NOT EXISTS FOR (r:Recipe) REQUIRE r.recipeId IS UNIQUE",
        "CREATE CONSTRAINT ingredient_code IF NOT EXISTS FOR (i:Ingredient) REQUIRE i.usdaCode IS UNIQUE",
        "CREATE CONSTRAINT allergen_name IF NOT EXISTS FOR (a:Allergen) REQUIRE a.name IS UNIQUE",
        "CREATE CONSTRAINT category_name IF NOT EXISTS FOR (c:Category) REQUIRE c.name IS UNIQUE",
        "CREATE INDEX product_nutriscore IF NOT EXISTS FOR (p:Product) ON (p.nutriScore)"
    ]
    with driver.session() as session:
        for cypher in constraints:
            session.run(cypher)
    driver.close()
    print("[Neo4j] All uniqueness constraints and indexes created successfully.")

if __name__ == "__main__":
    init_mongodb()
    init_neo4j()

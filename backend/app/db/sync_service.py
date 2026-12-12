import time
from typing import Dict, Any
from pymongo import MongoClient, WriteConcern
from neo4j import GraphDatabase

MONGO_PRIMARY_URI = "mongodb://localhost:27017/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

def upsert_product_with_rollback(payload: Dict[str, Any], simulate_neo4j_failure: bool = False) -> Dict[str, Any]:
    """
    Updates/Inserts a Product in MongoDB (w='majority') and synchronizes to Neo4j.
    If Neo4j fails, executes an application-level compensating rollback in MongoDB.
    """
    mongo_db = MongoClient(MONGO_PRIMARY_URI)["knowyournutrients"]
    products_col = mongo_db.products.with_options(write_concern=WriteConcern(w="majority"))

    barcode = payload["barcode"].strip()
    previous_doc = products_col.find_one({"barcode": barcode})

    new_doc = {
        "barcode": barcode,
        "productName": payload["productName"],
        "brand": payload["brand"],
        "category": payload["category"],
        "nutriScore": payload["nutriScore"].lower(),
        "nutritionPer100g": {
            "calories": float(payload["calories"]),
            "protein": float(payload["protein"]),
            "sugar": float(payload["sugar"]),
            "saturatedFat": float(payload.get("saturatedFat", 2.0)),
        },
        "ingredients": previous_doc["ingredients"] if previous_doc else [
            {"usdaCode": "USDA_1022", "name": "rolled oats", "rank": 1, "confidence": 0.95}
        ],
        "allergenTags": payload.get("allergenTags", []),
        "lastModified": int(time.time()),
        "avgRating": previous_doc["avgRating"] if previous_doc else 4.5,
        "reviewCount": previous_doc["reviewCount"] if previous_doc else 1,
    }

    # Step 1: Write to MongoDB Primary (w=majority)
    products_col.replace_one({"barcode": barcode}, new_doc, upsert=True)

    # Step 2: Sync to Neo4j (or trigger compensating rollback on error)
    try:
        if simulate_neo4j_failure:
            raise RuntimeError("Simulated Neo4j Bolt connection timeout during cross-DB sync!")

        driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        with driver.session() as session:
            session.run("""
                MERGE (p:Product {barcode: $barcode})
                SET p.productName = $productName,
                    p.brand = $brand,
                    p.nutriScore = $nutriScore,
                    p.calories = $calories,
                    p.protein = $protein,
                    p.sugar = $sugar
                WITH p
                OPTIONAL MATCH (p)-[oldRel:BELONGS_TO]->(:Category)
                DELETE oldRel
                MERGE (c:Category {name: $category})
                MERGE (p)-[:BELONGS_TO]->(c)
            """,
                barcode=barcode,
                productName=new_doc["productName"],
                brand=new_doc["brand"],
                nutriScore=new_doc["nutriScore"],
                calories=new_doc["nutritionPer100g"]["calories"],
                protein=new_doc["nutritionPer100g"]["protein"],
                sugar=new_doc["nutritionPer100g"]["sugar"],
                category=new_doc["category"],
            )
        driver.close()
        return {
            "status": "COMMITTED",
            "message": f"Product {barcode} committed to MongoDB (w=majority) & synced to Neo4j.",
            "rolledBack": False,
        }
    except Exception as exc:
        # Compensating Rollback in MongoDB
        if previous_doc:
            products_col.replace_one({"barcode": barcode}, previous_doc)
        else:
            products_col.delete_one({"barcode": barcode})
        return {
            "status": "ROLLED_BACK",
            "message": f"Neo4j sync failed ({exc}). Compensating rollback restored MongoDB state!",
            "rolledBack": True,
        }

def delete_product_dual_db(barcode: str) -> Dict[str, Any]:
    mongo_db = MongoClient(MONGO_PRIMARY_URI)["knowyournutrients"]
    res = mongo_db.products.with_options(write_concern=WriteConcern(w="majority")).delete_one({"barcode": barcode})
    mongo_db.reviews.with_options(write_concern=WriteConcern(w="majority")).delete_many({"productBarcode": barcode})

    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
    with driver.session() as session:
        session.run("MATCH (p:Product {barcode: $barcode}) DETACH DELETE p", barcode=barcode)
    driver.close()
    return {"deletedMongoCount": res.deleted_count, "deletedNeo4j": True}

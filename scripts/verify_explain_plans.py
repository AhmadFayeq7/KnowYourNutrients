from pymongo import MongoClient
from neo4j import GraphDatabase

MONGO_URI = "mongodb://localhost:27018/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

def verify_mongo_indexes():
    db = MongoClient(MONGO_URI)["knowyournutrients"]
    plan = db.products.find({"category": "Breakfast Cereals", "nutriScore": "a"}).explain()
    win_stage = plan["queryPlanner"]["winningPlan"]
    exec_stats = plan["executionStats"]
    print("=== MongoDB Explain Plan (Category + NutriScore Compound Index) ===")
    print(f"Winning Stage : {win_stage}")
    print(f"Docs Examined : {exec_stats['totalDocsExamined']} | Keys Examined: {exec_stats['totalKeysExamined']} | Exec Time: {exec_stats['executionTimeMillis']} ms")

def verify_neo4j_profile():
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
    with driver.session() as session:
        sample = session.run("MATCH (p:Product) RETURN p.barcode AS b LIMIT 1").single()["b"]
        res = session.run("""
            PROFILE
            MATCH (target:Product {barcode: $b})-[:BELONGS_TO]->(c:Category)<-[:BELONGS_TO]-(alt:Product)
            WHERE alt.nutriScore <= target.nutriScore
            RETURN count(alt) AS alternatives
        """, b=sample)
        summary = res.consume()
        print("\n=== Neo4j PROFILE Plan (Unique Barcode Index Seek) ===")
        print(f"Root Operator : {summary.profile['operatorType']} | Arguments: {summary.profile.get('args', {})}")
        print(f"Total DB Hits : {summary.profile.get('dbHits', 'See child operators')}")
    driver.close()

if __name__ == "__main__":
    verify_mongo_indexes()
    verify_neo4j_profile()

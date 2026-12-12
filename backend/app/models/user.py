from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
import uuid
from pymongo import MongoClient, WriteConcern
from neo4j import GraphDatabase
from backend.app.db.analytics import (
    get_secondary_db,
    agg_brand_nutritional_benchmark,
    agg_allergen_risk_matrix,
    agg_monthly_review_velocity,
    agg_recipe_protein_density,
    graph_safe_product_swaps,
    graph_recipe_allergen_adaptation,
    graph_ingredient_cooccurrence_hubs,
)

MONGO_PRIMARY_URI = "mongodb://localhost:27017/?directConnection=true"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "kyn_password123")

def get_primary_db():
    return MongoClient(MONGO_PRIMARY_URI)["knowyournutrients"]

class User(ABC):
    """<<abstract>> User base class: shared catalog & recipe discovery inherited by all 3 concrete roles."""

    def __init__(self, user_id: str, user_name: str, email: str, role: str):
        self.user_id = user_id
        self.user_name = user_name
        self.email = email
        self.role = role

    @abstractmethod
    def get_permissions(self) -> List[str]:
        pass

    def search_catalog(
        self,
        query: Optional[str] = None,
        category: Optional[str] = None,
        nutri_score: Optional[str] = None,
        excluded_allergens: Optional[List[str]] = None,
        limit: int = 24,
    ) -> List[Dict[str, Any]]:
        db = get_secondary_db()
        mongo_filter: Dict[str, Any] = {}
        if query:
            mongo_filter["$or"] = [
                {"productName": {"$regex": query, "$options": "i"}},
                {"brand": {"$regex": query, "$options": "i"}},
                {"barcode": {"$regex": query, "$options": "i"}},
            ]
        if category:
            mongo_filter["category"] = category
        if nutri_score:
            mongo_filter["nutriScore"] = nutri_score.lower()
        if excluded_allergens:
            mongo_filter["allergenTags"] = {"$nin": excluded_allergens}

        return list(db.products.find(mongo_filter, {"_id": 0}).sort("lastModified", -1).limit(limit))

    def view_product_360(self, barcode: str) -> Optional[Dict[str, Any]]:
        db = get_secondary_db()
        prod = db.products.find_one({"barcode": barcode}, {"_id": 0})
        if not prod:
            return None
        reviews = list(
            db.reviews.find({"productBarcode": barcode}, {"_id": 0})
            .sort("submittedAt", -1)
            .limit(15)
        )
        for r in reviews:
            if isinstance(r.get("submittedAt"), datetime):
                r["submittedAt"] = r["submittedAt"].isoformat()
        prod["recentReviews"] = reviews
        return prod

    def search_recipes(
        self,
        query: Optional[str] = None,
        max_calories: Optional[float] = None,
        excluded_allergens: Optional[List[str]] = None,
        limit: int = 15,
    ) -> List[Dict[str, Any]]:
        db = get_secondary_db()
        mongo_filter: Dict[str, Any] = {}
        if query:
            mongo_filter["title"] = {"$regex": query, "$options": "i"}
        if max_calories:
            mongo_filter["nutrition.calories"] = {"$lte": max_calories}
        if excluded_allergens:
            mongo_filter["allergenTags"] = {"$nin": excluded_allergens}
        return list(db.recipes.find(mongo_filter, {"_id": 0}).sort("avgRating", -1).limit(limit))


class Consumer(User):
    """Concrete Actor 1: Allergen profile, full Review CRUD, and Neo4j safe substitutions."""

    def __init__(self, user_id: str, user_name: str, email: str, allergen_profile: List[str]):
        super().__init__(user_id, user_name, email, "Consumer")
        self.allergen_profile = allergen_profile

    def get_permissions(self) -> List[str]:
        return ["SEARCH_CATALOG", "MANAGE_ALLERGENS", "CRUD_OWN_REVIEWS", "DISCOVER_SAFE_SWAPS"]

    def update_allergen_profile(self, allergens: List[str]) -> List[str]:
        db = get_primary_db()
        cleaned = sorted({a.strip().lower() for a in allergens if a.strip()})
        db.users.with_options(write_concern=WriteConcern(w="majority")).update_one(
            {"userId": self.user_id}, {"$set": {"allergenProfile": cleaned}}
        )
        self.allergen_profile = cleaned
        return cleaned

    def list_my_reviews(self) -> List[Dict[str, Any]]:
        db = get_secondary_db()
        revs = list(db.reviews.find({"userId": self.user_id}, {"_id": 0}).sort("submittedAt", -1))
        for r in revs:
            if isinstance(r.get("submittedAt"), datetime):
                r["submittedAt"] = r["submittedAt"].isoformat()
        return revs

    def upsert_review(self, barcode: str, rating: int, comment: str) -> Dict[str, Any]:
        db = get_primary_db()
        now = datetime.now(timezone.utc)
        review_doc = {
            "reviewId": f"REV_{uuid.uuid4().hex[:8].upper()}",
            "userId": self.user_id,
            "userName": self.user_name,
            "productBarcode": barcode,
            "rating": max(1, min(5, int(rating))),
            "comment": comment.strip(),
            "submittedAt": now,
        }
        db.reviews.with_options(write_concern=WriteConcern(w="majority")).update_one(
            {"userId": self.user_id, "productBarcode": barcode},
            {"$set": review_doc},
            upsert=True,
        )
        self._recalculate_product_rating(db, barcode)
        review_doc["submittedAt"] = now.isoformat()
        return review_doc

    def delete_review(self, barcode: str) -> bool:
        db = get_primary_db()
        res = db.reviews.with_options(write_concern=WriteConcern(w="majority")).delete_one(
            {"userId": self.user_id, "productBarcode": barcode}
        )
        if res.deleted_count > 0:
            self._recalculate_product_rating(db, barcode)
            return True
        return False

    def _recalculate_product_rating(self, db, barcode: str):
        stats = list(
            db.reviews.aggregate([
                {"$match": {"productBarcode": barcode}},
                {"$group": {"_id": "$productBarcode", "avg": {"$avg": "$rating"}, "cnt": {"$sum": 1}}},
            ])
        )
        avg_val = round(stats[0]["avg"], 2) if stats else 0.0
        cnt_val = stats[0]["cnt"] if stats else 0
        db.products.with_options(write_concern=WriteConcern(w="majority")).update_one(
            {"barcode": barcode},
            {"$set": {"avgRating": avg_val, "reviewCount": cnt_val}},
        )

    def find_safe_product_swaps(self, barcode: str, override_allergens: Optional[List[str]] = None):
        allergens = override_allergens if override_allergens is not None else self.allergen_profile
        return graph_safe_product_swaps(barcode, allergens)

    def adapt_recipe_for_allergens(self, recipe_id: str, override_allergens: Optional[List[str]] = None):
        allergens = override_allergens if override_allergens is not None else self.allergen_profile
        return graph_recipe_allergen_adaptation(recipe_id, allergens)


class NutritionAnalyst(User):
    """Concrete Actor 2: Executes multi-stage MongoDB aggregations & Neo4j hub analytics."""

    def __init__(self, user_id: str, user_name: str, email: str, department: str = "Nutrition Research"):
        super().__init__(user_id, user_name, email, "NutritionAnalyst")
        self.department = department

    def get_permissions(self) -> List[str]:
        return ["SEARCH_CATALOG", "RUN_AGGREGATIONS", "RUN_GRAPH_ANALYTICS"]

    def get_dashboard_analytics(self, min_products: int = 5) -> Dict[str, Any]:
        return {
            "brandBenchmark": agg_brand_nutritional_benchmark(min_products=min_products),
            "allergenRiskMatrix": agg_allergen_risk_matrix(),
            "monthlyReviewVelocity": agg_monthly_review_velocity(),
            "recipeProteinDensity": agg_recipe_protein_density(),
            "ingredientCooccurrenceHubs": graph_ingredient_cooccurrence_hubs(limit=10),
        }


class Administrator(User):
    """Concrete Actor 3: Full Dual-Database CRUD (Products, Recipes, Users) & Consistency Audit."""

    def __init__(self, user_id: str, user_name: str, email: str, admin_level: str = "SUPER_ADMIN"):
        super().__init__(user_id, user_name, email, "Administrator")
        self.admin_level = admin_level

    def get_permissions(self) -> List[str]:
        return ["SEARCH_CATALOG", "CRUD_PRODUCTS_DUAL_DB", "CRUD_RECIPES_DUAL_DB", "MANAGE_USERS", "VERIFY_CROSS_DB_SYNC"]

    def verify_cross_db_consistency(self) -> Dict[str, Any]:
        mongo_db = get_primary_db()
        m_prods = mongo_db.products.count_documents({})
        m_recs = mongo_db.recipes.count_documents({})
        m_users = mongo_db.users.count_documents({})
        m_revs = mongo_db.reviews.count_documents({})

        driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        with driver.session() as session:
            n_prods = session.run("MATCH (p:Product) RETURN count(p) AS c").single()["c"]
            n_recs = session.run("MATCH (r:Recipe) RETURN count(r) AS c").single()["c"]
            n_ings = session.run("MATCH (i:Ingredient) RETURN count(i) AS c").single()["c"]
            n_subs = session.run("MATCH ()-[r:SAFE_SUBSTITUTE_FOR]->() RETURN count(r) AS c").single()["c"]
        driver.close()

        return {
            "inSync": (m_prods == n_prods) and (m_recs == n_recs),
            "mongo": {"products": m_prods, "recipes": m_recs, "users": m_users, "reviews": m_revs},
            "neo4j": {"products": n_prods, "recipes": n_recs, "ingredients": n_ings, "substitutionEdges": n_subs},
        }

    def list_users(self) -> List[Dict[str, Any]]:
        db = get_primary_db()
        users = list(db.users.find({}, {"_id": 0, "passwordHash": 0}))
        for u in users:
            if isinstance(u.get("createdAt"), datetime):
                u["createdAt"] = u["createdAt"].isoformat()
        return users

    def create_user(self, user_name: str, email: str, role: str, allergens: List[str]) -> Dict[str, Any]:
        db = get_primary_db()
        if role not in {"Consumer", "NutritionAnalyst", "Administrator"}:
            raise ValueError("Invalid role: must be Consumer, NutritionAnalyst, or Administrator")
        prefix = {"Consumer": "USR_CONS_", "NutritionAnalyst": "USR_ANALYST_", "Administrator": "USR_ADMIN_"}[role]
        uid = f"{prefix}{uuid.uuid4().hex[:4].upper()}"
        doc = {
            "userId": uid,
            "userName": user_name.strip(),
            "email": email.strip().lower(),
            "role": role,
            "allergenProfile": sorted({a.strip().lower() for a in allergens if a.strip()}) if role == "Consumer" else [],
            "createdAt": datetime.now(timezone.utc),
        }
        db.users.with_options(write_concern=WriteConcern(w="majority")).insert_one(doc)
        doc.pop("_id", None)
        doc["createdAt"] = doc["createdAt"].isoformat()
        return doc

    def delete_user(self, target_user_id: str) -> bool:
        db = get_primary_db()
        res = db.users.with_options(write_concern=WriteConcern(w="majority")).delete_one({"userId": target_user_id})
        db.reviews.with_options(write_concern=WriteConcern(w="majority")).delete_many({"userId": target_user_id})
        return res.deleted_count > 0

    def create_recipe_dual_db(self, recipe_id: str, title: str, cuisine: str, calories: float, protein: float, sugar: float, usda_codes: List[str]) -> Dict[str, Any]:
        db = get_primary_db()
        driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        with driver.session() as session:
            ing_rows = [dict(r) for r in session.run(
                "MATCH (i:Ingredient) WHERE i.usdaCode IN $codes RETURN i.usdaCode AS code, i.name AS name",
                codes=usda_codes
            )]
            al_rows = [r["a"] for r in session.run(
                "MATCH (i:Ingredient)-[:TRIGGERS_ALLERGEN]->(a:Allergen) WHERE i.usdaCode IN $codes RETURN DISTINCT a.name AS a",
                codes=usda_codes
            )]

        doc = {
            "recipeId": recipe_id.strip(),
            "title": title.strip(),
            "cuisine": cuisine.strip(),
            "prepMinutes": 25,
            "servings": 2,
            "nutrition": {"calories": float(calories), "protein": float(protein), "sugar": float(sugar)},
            "ingredients": [{"usdaCode": x["code"], "name": x["name"], "quantityGrams": 100, "unit": "100g"} for x in ing_rows],
            "allergenTags": sorted(al_rows),
            "avgRating": 4.8,
            "reviewCount": 1,
        }
        db.recipes.with_options(write_concern=WriteConcern(w="majority")).replace_one({"recipeId": doc["recipeId"]}, doc, upsert=True)

        with driver.session() as session:
            session.run("""
                MERGE (r:Recipe {recipeId: $recipeId})
                SET r.title = $title, r.cuisine = $cuisine, r.calories = $calories, r.protein = $protein, r.avgRating = 4.8
                WITH r
                OPTIONAL MATCH (r)-[old:USES]->(:Ingredient) DELETE old
                WITH r
                UNWIND $codes AS code
                MATCH (i:Ingredient {usdaCode: code})
                MERGE (r)-[:USES {quantityGrams: 100}]->(i)
            """, recipeId=doc["recipeId"], title=doc["title"], cuisine=doc["cuisine"], calories=doc["nutrition"]["calories"], protein=doc["nutrition"]["protein"], codes=usda_codes)
        driver.close()
        return doc

    def delete_recipe_dual_db(self, recipe_id: str) -> bool:
        db = get_primary_db()
        res = db.recipes.with_options(write_concern=WriteConcern(w="majority")).delete_one({"recipeId": recipe_id})
        driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
        with driver.session() as session:
            session.run("MATCH (r:Recipe {recipeId: $recipeId}) DETACH DELETE r", recipeId=recipe_id)
        driver.close()
        return res.deleted_count > 0

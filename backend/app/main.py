from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from typing import List, Optional
import hashlib
from backend.app.models.user import Consumer, NutritionAnalyst, Administrator, get_secondary_db, get_primary_db
from backend.app.db.sync_service import upsert_product_with_rollback, delete_product_dual_db

app = FastAPI(title="KnowYourNutrients Multi-Model API", version="3.0.0")

def load_actor(user_id: str):
    db = get_secondary_db()
    u = db.users.find_one({"userId": user_id}, {"_id": 0})
    if not u:
        raise HTTPException(status_code=404, detail="Authenticated user not found")
    role = u["role"]
    if role == "Consumer":
        return Consumer(u["userId"], u["userName"], u["email"], u.get("allergenProfile", []))
    elif role == "NutritionAnalyst":
        return NutritionAnalyst(u["userId"], u["userName"], u["email"], u.get("department", "Public Health"))
    elif role == "Administrator":
        return Administrator(u["userId"], u["userName"], u["email"], u.get("adminLevel", "SUPER_ADMIN"))
    raise HTTPException(status_code=400, detail="Unsupported role")

class LoginReq(BaseModel):
    email: str
    password: str

class RegisterReq(BaseModel):
    userName: str
    email: str
    password: str
    role: str = "Consumer"
    allergens: List[str] = []

class AllergenUpdateReq(BaseModel):
    userId: str
    allergens: List[str]

class ReviewUpsertReq(BaseModel):
    userId: str
    barcode: str
    rating: int
    comment: str

class ProductGovernanceReq(BaseModel):
    adminUserId: str
    barcode: str
    productName: str
    brand: str
    category: str
    nutriScore: str
    calories: float
    protein: float
    sugar: float
    allergenTags: List[str] = []
    simulateNeo4jFailure: bool = False

class RecipeGovernanceReq(BaseModel):
    adminUserId: str
    recipeId: str
    title: str
    cuisine: str
    calories: float
    protein: float
    sugar: float
    usdaCodes: List[str]

class UserCreateReq(BaseModel):
    adminUserId: str
    userName: str
    email: str
    role: str
    allergens: List[str] = []

@app.get("/", response_class=HTMLResponse)
def serve_ui():
    with open("frontend/index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.post("/api/auth/login")
def login_user(req: LoginReq):
    db = get_secondary_db()
    user = db.users.find_one({"email": req.email.strip().lower()}, {"_id": 0})
    if not user:
        raise HTTPException(status_code=401, detail="Invalid email or password")
    # Accept demo password 'kyn_demo' or SHA-256 match
    pw_hash = hashlib.sha256(req.password.encode()).hexdigest()
    if req.password != "kyn_demo" and user.get("passwordHash") not in {pw_hash, "hashed_pw_demo"}:
        raise HTTPException(status_code=401, detail="Invalid credentials")
    actor = load_actor(user["userId"])
    return {
        "userId": actor.user_id,
        "userName": actor.user_name,
        "email": actor.email,
        "role": actor.role,
        "permissions": actor.get_permissions(),
        "allergenProfile": getattr(actor, "allergen_profile", []),
    }

@app.post("/api/auth/register")
def register_consumer(req: RegisterReq):
    if req.role not in {"Consumer", "NutritionAnalyst"}:
        raise HTTPException(status_code=403, detail="Self-registration is restricted to Consumer or NutritionAnalyst roles")
    db = get_primary_db()
    if db.users.find_one({"email": req.email.strip().lower()}):
        raise HTTPException(status_code=409, detail="Email already registered")
    admin = Administrator("USR_ADMIN_01", "System", "admin@kyn.it")
    created = admin.create_user(req.userName, req.email, req.role, req.allergens)
    pw_hash = hashlib.sha256(req.password.encode()).hexdigest()
    db.users.update_one({"userId": created["userId"]}, {"$set": {"passwordHash": pw_hash}})
    actor = load_actor(created["userId"])
    return {
        "userId": actor.user_id,
        "userName": actor.user_name,
        "email": actor.email,
        "role": actor.role,
        "permissions": actor.get_permissions(),
        "allergenProfile": getattr(actor, "allergen_profile", []),
    }

@app.get("/api/products")
def search_products(
    userId: str,
    q: Optional[str] = None,
    category: Optional[str] = None,
    nutriScore: Optional[str] = None,
    excludeAllergens: Optional[str] = None,
    limit: int = 12,
):
    actor = load_actor(userId)
    excluded = [a.strip() for a in excludeAllergens.split(",") if a.strip()] if excludeAllergens else None
    return actor.search_catalog(query=q, category=category, nutri_score=nutriScore, excluded_allergens=excluded, limit=limit)

@app.get("/api/products/{barcode}")
def product_detail(barcode: str, userId: str):
    actor = load_actor(userId)
    detail = actor.view_product_360(barcode)
    if not detail:
        raise HTTPException(status_code=404, detail="Product not found")
    return detail

@app.get("/api/products/{barcode}/safe-swaps")
def product_safe_swaps(barcode: str, userId: str, allergens: Optional[str] = None):
    actor = load_actor(userId)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    override = [a.strip() for a in allergens.split(",") if a.strip()] if allergens is not None else None
    return actor.find_safe_product_swaps(barcode, override)

@app.get("/api/recipes")
def list_recipes(userId: str, q: Optional[str] = None, maxCalories: Optional[float] = None):
    actor = load_actor(userId)
    return actor.search_recipes(query=q, max_calories=maxCalories, limit=12)

@app.get("/api/recipes/{recipe_id}/adapt")
def adapt_recipe(recipe_id: str, userId: str, allergens: Optional[str] = None):
    actor = load_actor(userId)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    override = [a.strip() for a in allergens.split(",") if a.strip()] if allergens is not None else None
    return actor.adapt_recipe_for_allergens(recipe_id, override)

@app.post("/api/consumer/allergens")
def update_consumer_allergens(req: AllergenUpdateReq):
    actor = load_actor(req.userId)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    return {"userId": actor.user_id, "allergenProfile": actor.update_allergen_profile(req.allergens)}

@app.get("/api/consumer/{user_id}/reviews")
def get_consumer_reviews(user_id: str):
    actor = load_actor(user_id)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    return actor.list_my_reviews()

@app.post("/api/consumer/reviews")
def submit_review(req: ReviewUpsertReq):
    actor = load_actor(req.userId)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    return actor.upsert_review(req.barcode, req.rating, req.comment)

@app.delete("/api/consumer/reviews/{barcode}")
def remove_review(barcode: str, userId: str):
    actor = load_actor(userId)
    if not isinstance(actor, Consumer):
        raise HTTPException(status_code=403, detail="Consumer role required")
    return {"deleted": actor.delete_review(barcode)}

@app.get("/api/analyst/dashboard")
def analyst_dashboard(userId: str, minProducts: int = 25):
    actor = load_actor(userId)
    if not isinstance(actor, NutritionAnalyst):
        raise HTTPException(status_code=403, detail="NutritionAnalyst role required")
    return actor.get_dashboard_analytics(min_products=minProducts)

@app.get("/api/admin/consistency")
def admin_consistency(adminUserId: str):
    actor = load_actor(adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return actor.verify_cross_db_consistency()

@app.post("/api/admin/products")
def admin_upsert_product(req: ProductGovernanceReq):
    actor = load_actor(req.adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return upsert_product_with_rollback(req.model_dump(), simulate_neo4j_failure=req.simulateNeo4jFailure)

@app.delete("/api/admin/products/{barcode}")
def admin_delete_product(barcode: str, adminUserId: str):
    actor = load_actor(adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return delete_product_dual_db(barcode)

@app.post("/api/admin/recipes")
def admin_create_recipe(req: RecipeGovernanceReq):
    actor = load_actor(req.adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return actor.create_recipe_dual_db(req.recipeId, req.title, req.cuisine, req.calories, req.protein, req.sugar, req.usdaCodes)

@app.delete("/api/admin/recipes/{recipe_id}")
def admin_delete_recipe(recipe_id: str, adminUserId: str):
    actor = load_actor(adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return {"deleted": actor.delete_recipe_dual_db(recipe_id)}

@app.get("/api/admin/users")
def admin_list_users(adminUserId: str):
    actor = load_actor(adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return actor.list_users()

@app.post("/api/admin/users")
def admin_create_user(req: UserCreateReq):
    actor = load_actor(req.adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return actor.create_user(req.userName, req.email, req.role, req.allergens)

@app.delete("/api/admin/users/{target_user_id}")
def admin_delete_user(target_user_id: str, adminUserId: str):
    actor = load_actor(adminUserId)
    if not isinstance(actor, Administrator):
        raise HTTPException(status_code=403, detail="Administrator role required")
    return {"deleted": actor.delete_user(target_user_id)}

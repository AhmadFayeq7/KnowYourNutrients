# KnowYourNutrients

**Multi-Model Document and Graph Platform for Personalized Nutrition Discovery and Allergen-Safe Substitution**  
*Large-Scale and Multi-Structured Databases — University of Pisa*

## Architecture Overview
- **Document Store (`MongoDB 7.0` 3-Node Replica Set `rs0`):** Stores semi-structured product catalogs (`150,000` Open Food Facts SKUs), canonical `USDA FoodData Central` ingredients (`8,000`), `Food.com` recipes (`100,000`), and consumer reviews (`300,000`), routing analytical aggregations to secondary replicas (`mongo2:27018`).
- **Graph Store (`Neo4j 5.26 Community` + `APOC`):** Models ingredient-allergen triggers (`:TRIGGERS_ALLERGEN`) and directed substitution weights (`:SAFE_SUBSTITUTE_FOR`) for 3-hop product swaps and variable-length recipe adaptations.
- **Application Layer (`FastAPI` + `Python OOP`):** Enforces role-based access control across three authenticated UML actors (`Consumer`, `NutritionAnalyst`, `Administrator`) inheriting from `<<abstract>> User`, with atomic dual-writes and application-level compensating rollbacks.

## Quick Start
1. **Start Databases:**
   ```bash
   docker-compose up -d
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python etl/load_full_scale.py
uvicorn backend.app.main:app --reload --port 8000

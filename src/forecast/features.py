"""Feature contract shared by training (01) and scoring (02)."""
import pandas as pd

CATEGORY_CODES = {"Fresh": 0, "Dairy": 1, "Beverages": 2, "Dry Goods": 3, "Household": 4}
FEATURES = ["dow", "promo_flag", "lag_7", "lag_14", "lag_21", "lag_28", "mean_7_asof",
            "mean_28_asof", "max_temp_f", "sq_ft", "unit_price", "category_code"]
RAW_COLUMNS = [c for c in FEATURES if c != "category_code"] + ["category"]


def to_model_matrix(pdf: pd.DataFrame) -> pd.DataFrame:
    out = pdf.copy()
    out["category_code"] = out["category"].map(CATEGORY_CODES).fillna(-1)
    return out[FEATURES].astype("float64")

import numpy as np
import pandas as pd
from src.forecast.features import FEATURES, RAW_COLUMNS, to_model_matrix
from src.forecast.metrics import bias, mape, wape


def test_model_matrix_columns_and_category_codes():
    pdf = pd.DataFrame({c: [1.0, 2.0] for c in RAW_COLUMNS if c != "category"})
    pdf["category"] = ["Beverages", "Unknown"]
    X = to_model_matrix(pdf)
    assert list(X.columns) == FEATURES
    assert X["category_code"].tolist() == [2.0, -1.0]


def test_metrics():
    y, yhat = np.array([10, 10, 0]), np.array([8, 12, 1])
    assert wape(y, yhat) == (2 + 2 + 1) / 20
    assert mape(y, yhat) == 0.2
    assert bias(y, yhat) == (1) / 20

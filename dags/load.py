import os
from airflow.sdk import asset
import pandas as pd
from transform import transform_airquality

OBJECT_STORAGE_SYSTEM = os.getenv(
    "OBJECT_STORAGE_SYSTEM", default="file"
)
OBJECT_STORAGE_CONN_ID = os.getenv(
    "OBJECT_STORAGE_CONN_ID", default=None
)
OBJECT_STORAGE_PATH_AIRQUALITY = os.getenv(
    "OBJECT_STORAGE_PATH_AIRQUALITY",
    default="include"
)

@asset(
    schedule=[transform_airquality]
)
def store_airdata(context: dict) -> None:
    """
    Formats the air quality csv data
    """
    from airflow.sdk import ObjectStoragePath

    object_storage_path = ObjectStoragePath(
        f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_AIRQUALITY}",
            conn_id=OBJECT_STORAGE_CONN_ID,
    )

    date = context["dag_run"].run_after.strftime(
        "%Y-%m-%d"
    )

    selected_data = context["ti"].xcom_pull(
        dag_id="transformed_airquality",
        task_ids=["transformed_airquality"],
        key="return_value",
        include_prior_dates=True
    )

    # data_storage_path = (
    #     object_storage_path / "airquality.csv"
    # )

    date_storage_path = (
        object_storage_path / f"{date}_airquality.csv"
    )

    _df = pd.DataFrame(selected_data)
    final_csv = str(date_storage_path)
  
    # os.makedirs(date_storage_path, exist_ok=True)
    
    return _df.to_csv(f"{date}_airquality.csv", index=False)

store_airdata()
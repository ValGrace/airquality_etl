from datetime import datetime
from airflow.sdk import asset
from extract import airquality_data

# air_data = airquality_data()

@asset(schedule=[airquality_data])
def transform_airquality(context: dict) -> list:
    cleaned_data = []
    airquality_data = context["ti"].xcom_pull(
        dag_id="airquality_data",
        task_ids=["airquality_data"],
        key="return_value",
        include_prior_dates=True,
    )
    # cleaned_data = airquality_data[0].get("list")
    
    for data in airquality_data[0].get("list"):
        
        cleaned_data.append({
            "aqi": data.get("main", {}).get("aqi"),
            "component_co": data.get("components", {}).get("co"),
            "component_no2": data.get("components", {}).get("no2"),
            "component_o3": data.get("components", {}).get("o3"),
            "component_so2": data.get("components", {}).get("so2"),
            "component_pm2_5": data.get("components", {}).get("pm2_5"),
            "component_pm10": data.get("components", {}).get("pm10"),
            "time": data.get("dt"),
            "inserted_at": datetime.now()
        })
    print(cleaned_data)
    return cleaned_data

# transform_airquality(air_data)
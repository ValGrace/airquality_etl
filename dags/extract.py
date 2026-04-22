import requests
# from config import WEATHER_API_KEY
from airflow.sdk import asset

@asset(schedule="@daily")
def airquality_data():
    lat = -2.269557
    lon = 40.900642
    response = requests.get(f"http://api.openweathermap.org/data/2.5/air_pollution/history?lat={lat}&lon={lon}&start=1756674000&end=1776426799&appid=")


    response.raise_for_status()
    
    data = response.json()
    
    return data

# airquality_data()
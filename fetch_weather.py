import requests
import json
import os

from datetime import datetime

API_KEY = "de64d58e426c61c650ff714ae6103394"

cities = ["Budapest", "London", "Berlin", "Bucharest", "Prague"]

folder = f"data/raw/{datetime.now().strftime('%Y-%m-%d')}"
os.makedirs(folder, exist_ok=True)

for city in cities:
    url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()

    timestamp = datetime.now().strftime('%H-%M-%S')
    filename = f"{folder}/{city.lower()}_{timestamp}.json"
    
    with open(filename, "w") as f:
        json.dump(data, f, indent=2)
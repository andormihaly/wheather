import azure.functions as func
import requests
import json

from datetime import datetime
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient
from azure.keyvault.secrets import SecretClient

app = func.FunctionApp()

@app.route(route="ingest_weather", auth_level=func.AuthLevel.FUNCTION)
def ingest_weather(req: func.HttpRequest) -> func.HttpResponse:

    KEY_VAULT_URL = "https://andorskv.vault.azure.net/"
    SECRET_NAME = "openweather-api-key"

    credential = DefaultAzureCredential()

    secret_client = SecretClient(
        vault_url=KEY_VAULT_URL,
        credential=credential
    )

    API_KEY = secret_client.get_secret(SECRET_NAME).value

    CONNECTION_STRING = secret_client.get_secret(
        "weatherstorageconnectionstring"
    ).value

    CONTAINER_NAME = "raw"

    blob_service_client = BlobServiceClient.from_connection_string(
        CONNECTION_STRING
    )

    container_client = blob_service_client.get_container_client(
        CONTAINER_NAME
    )

    cities = [
        "Budapest",
        "London",
        "Berlin",
        "Bucharest",
        "Prague"
    ]

    try:
        for city in cities:

            url = (
                f"https://api.openweathermap.org/data/2.5/weather"
                f"?q={city}&appid={API_KEY}&units=metric"
            )

            response = requests.get(url)

            data = response.json()

            timestamp = datetime.now().strftime('%H-%M-%S')

            date_folder = datetime.now().strftime('%Y-%m-%d')

            blob_name = (
                f"{date_folder}/{city.lower()}_{timestamp}.json"
            )

            container_client.upload_blob(
                name=blob_name,
                data=json.dumps(data, indent=2),
                overwrite=True
            )
    except Exception as e:
        response = { "new_data": False, "message": "Weather data ingestion failed"}
        return func.HttpResponse(json.dumps(response), mimetype="application/json", status_code=500)


    response = {"new_data": True,"message": "Weather data ingested successfully"}

    return func.HttpResponse(json.dumps(response), mimetype="application/json", status_code=200)
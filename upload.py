import os
import requests

FUSEKI_URL = "http://localhost:3030"
DATASET = "RDF_SAMPLE_DATASETS"
FOLDER = r"C:\Users\farih\Desktop\demo_datasets"

for filename in os.listdir(FOLDER):
    if filename.endswith(".ttl"):
        filepath = os.path.join(FOLDER, filename)
        graph_name = filename.replace(".ttl", "")
        graph_uri = f"http://example.org/graphs/{graph_name}"
        
        upload_url = f"{FUSEKI_URL}/{DATASET}/data?graph={graph_uri}"
        
        with open(filepath, 'rb') as f:
            response = requests.put(upload_url, data=f, headers={'Content-Type': 'text/turtle'})
        
        if response.status_code in [200, 201, 204]:
            print(f" {filename}")
        else:
            print(f" {filename} - Error: {response.status_code}")
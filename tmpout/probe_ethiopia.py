import json
import urllib.request

query = "ethiopia news"
embed_request = urllib.request.Request(
    "http://ollama-embedding:11434/api/embed",
    data=json.dumps({"model": "bge-m3", "input": query}).encode(),
    headers={"Content-Type": "application/json"},
)
vector = json.load(urllib.request.urlopen(embed_request))["embeddings"][0]
search_request = urllib.request.Request(
    "http://qdrant:6333/collections/duka_articles/points/search",
    data=json.dumps({"vector": vector, "limit": 20, "with_payload": True}).encode(),
    headers={"Content-Type": "application/json"},
)
response = json.load(urllib.request.urlopen(search_request))
for hit in response.get("result", [])[:20]:
    payload = hit.get("payload", {})
    print(
        f'{hit.get("score", 0):.4f} {payload.get("language")} '
        f'{payload.get("url")} {payload.get("text_summary", "")[:180]}'
    )

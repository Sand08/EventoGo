# EventCast (EventoGo)

**An event-driven Kafka pipeline that finds German cities near you, enriches them with live weather, adds upcoming events, and stores everything in MongoDB, with a Streamlit map UI on top.**

You enter a base city and a search radius. The request flows through Kafka: one service finds all cities within the radius, another fetches the current weather for each city from Open-Meteo, and the app looks up events from Ticketmaster. Kafka Connect sink connectors persist cities, weather and events in MongoDB.

## Architecture

```mermaid
flowchart LR
    UI[Streamlit app<br/>app.py] -- city_requests --> K[(Kafka)]
    K -- city_requests --> FC[fetch_cities.py<br/>cities within radius<br/>geodesic distance]
    FC -- city_data --> K
    K -- city_data --> WP[weather_producer.py<br/>Open-Meteo API]
    WP -- weather_data --> K
    UI -- Ticketmaster API --> EV[Events]
    EV -- events --> K
    K --> KC[Kafka Connect<br/>MongoDB sink connectors]
    KC --> M[(MongoDB<br/>eventcast: cities, weather, event)]
    WP -. session file .-> UI
```

## Components

| File | Role |
|---|---|
| `app.py` | Streamlit UI ("EventCast"): search parameters (city, radius, weather preference, event type, date range), sends requests to Kafka, shows weather and events on a Folium map |
| `fetch_cities.py` | Kafka consumer of `city_requests`; finds all German cities within the radius (geodesic distance from `german_cities.csv`) and publishes them to `city_data` |
| `weather_producer.py` | Kafka consumer of `city_data`; fetches current weather from the Open-Meteo API, categorises it, publishes to `weather_data` and writes a session file for the UI |
| `file-sink-*.json` | Kafka Connect configurations: MongoDB sink connectors for the `city_data`, `weather_data` and `events` topics |
| `mongopy.py` | Helper to inspect the MongoDB collections (sample weather/events, most-searched city) |
| `docker-compose.yml`, `Dockerfile` | Zookeeper, Kafka, Kafka Connect (with the MongoDB and file connector plugins from `plugins/`) and MongoDB |

## Tech stack

Python · Apache Kafka · Kafka Connect · MongoDB · Docker Compose · Streamlit · Folium · Open-Meteo API · Ticketmaster Discovery API

## Running it

### 1. Start the infrastructure

```bash
docker compose up -d --build
```

### 2. Register the MongoDB sink connectors

```bash
for f in file-sink-cities.json file-sink-weather-session.json file-sink-events.json; do
  curl -X POST -H "Content-Type: application/json" --data @"$f" http://localhost:8083/connectors
done
```

### 3. Install Python dependencies and set your API key

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # add your Ticketmaster API key
export $(cat .env | xargs)
```

Get a free key at [developer.ticketmaster.com](https://developer.ticketmaster.com/). Never commit `.env`.

### 4. Start the services and the app (separate terminals)

```bash
python fetch_cities.py
python weather_producer.py
streamlit run app.py
```

## Author

**Sandeep Sharma**, data and AI engineer based in Freiburg, Germany. [LinkedIn](https://www.linkedin.com/in/sandeep-sharma-75b3aa14b) · [GitHub](https://github.com/Sand08)

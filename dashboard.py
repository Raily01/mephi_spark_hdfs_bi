import time

import requests

URL = "http://metabase:3000"
EMAIL = "citybikes@example.com"
PASSWORD = "CityBikes-local-2026"
TITLE = "Велопрокат CityBikes"
session = requests.Session()


def api(method, path, body=None):
    response = session.request(method, URL + "/api" + path, json=body, timeout=60)
    if not response.ok:
        raise RuntimeError(f"{path}: {response.status_code} {response.text}")
    return response.json()


def main():
    for _ in range(60):
        try:
            if api("GET", "/health").get("status") == "ok":
                break
        except (requests.RequestException, RuntimeError):
            pass
        time.sleep(3)
    else:
        raise RuntimeError("metabase не запустился")

    settings = api("GET", "/session/properties")
    if not settings.get("has-user-setup") and (token := settings.get("setup-token")):
        login = api("POST", "/setup", {
            "token": token,
            "user": {"first_name": "CityBikes", "last_name": "Local", "email": EMAIL, "password": PASSWORD},
            "prefs": {"site_name": "CityBikes", "site_locale": "ru", "allow_tracking": False},
        })
    else:
        login = api("POST", "/session", {"username": EMAIL, "password": PASSWORD})
    session.headers["X-Metabase-Session"] = login["id"]

    databases = api("GET", "/database")["data"]
    database = next((db for db in databases if db["name"] == "CityBikes"), None)
    if database is None:
        database = api("POST", "/database", {
            "engine": "clickhouse", "name": "CityBikes",
            "details": {
                "host": "clickhouse", "port": 8123, "dbname": "citybikes",
                "user": "citybikes", "password": "citybikes", "ssl": False,
            },
        })

    dashboards = api("GET", "/dashboard")
    dashboard = next((d for d in dashboards if d["name"] == TITLE), None)
    if dashboard:
        print(f"http://localhost:3010/dashboard/{dashboard['id']}")
        return
    metrics = [
        ("Сети", "scalar", "SELECT uniqExact(network_id) AS networks FROM citybikes.bike_stations"),
        ("Станции", "scalar", "SELECT countIf(station_id IS NOT NULL) AS stations FROM citybikes.bike_stations"),
        ("Сети без станций, %", "scalar", """
            SELECT round(100 * uniqExactIf(network_id, station_id IS NULL)
                / uniqExact(network_id), 1) AS percent FROM citybikes.bike_stations
        """),
        ("Сети с наибольшим числом станций", "bar", """
            SELECT network_name, count() AS stations FROM citybikes.bike_stations
            WHERE station_id IS NOT NULL GROUP BY network_id, network_name
            ORDER BY stations DESC, network_name LIMIT 10
        """),
        ("Города с наибольшим числом станций", "bar", """
            SELECT concat(city, ', ', country) AS city_country, count() AS stations
            FROM citybikes.bike_stations WHERE station_id IS NOT NULL AND city != ''
            GROUP BY city, country ORDER BY stations DESC, city_country LIMIT 10
        """),
        ("Свободные велосипеды, электровелосипеды и оплата", "table", """
            SELECT sum(free_bikes) AS free_bikes,
                   countIf(has_ebikes OR ebikes > 0) AS stations_with_ebikes,
                   countIf(has(payment, 'phone')) AS stations_with_phone_payment,
                   countIf(has(payment, 'creditcard') OR has(payment, 'debitcard')
                       OR has(payment, 'card')) AS stations_with_card_payment
            FROM citybikes.bike_stations WHERE station_id IS NOT NULL
        """),
    ]
    positions = [(0, 0, 8, 3), (0, 8, 8, 3), (0, 16, 8, 3),
                 (3, 0, 12, 9), (3, 12, 12, 9), (12, 0, 24, 5)]
    cards = []
    for index, ((name, display, sql), (row, col, width, height)) in enumerate(zip(metrics, positions)):
        card = api("POST", "/card", {
            "name": name, "display": display, "visualization_settings": {},
            "dataset_query": {
                "type": "native", "database": database["id"], "native": {"query": sql.strip()},
            },
        })
        result = api("POST", f"/card/{card['id']}/query", {})
        if result.get("status") != "completed":
            raise RuntimeError(f"не удалось выполнить вопрос «{name}»: {result.get('error')}")
        print(name, result["data"]["rows"][:1])
        cards.append({"id": -index - 1, "card_id": card["id"], "row": row, "col": col,
                      "size_x": width, "size_y": height, "parameter_mappings": []})
    dashboard = api("POST", "/dashboard", {"name": TITLE})
    api("PUT", f"/dashboard/{dashboard['id']}/cards", {"cards": cards})
    print(f"http://localhost:3010/dashboard/{dashboard['id']}")


if __name__ == "__main__":
    main()

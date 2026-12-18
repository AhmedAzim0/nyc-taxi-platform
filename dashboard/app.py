import os
import pandas as pd
import plotly.express as px
import requests
from dash import Dash, Input, Output, dcc, html

API_BASE_URL = os.getenv("API_BASE_URL", "http://api:8000")

app = Dash(__name__)
app.title = "NYC Taxi Analytics Dashboard"

app.layout = html.Div(
    style={"fontFamily": "Inter, Arial, sans-serif", "padding": "24px", "backgroundColor": "#f8fafc"},
    children=[
        html.H1("NYC Yellow Taxi Historical & Batch Analytics", style={"color": "#0f172a"}),
        dcc.Interval(id="refresh-timer", interval=5000, n_intervals=0),
        html.Div(
            id="kpi-cards",
            style={"display": "grid", "gridTemplateColumns": "repeat(4, 1fr)", "gap": "16px", "marginBottom": "24px"},
        ),
        html.Div(
            style={"display": "grid", "gridTemplateColumns": "1fr 1fr", "gap": "20px"},
            children=[
                dcc.Graph(id="zones-bar-chart"),
                dcc.Graph(id="payment-pie-chart"),
            ],
        ),
        html.H2("January 2024 trip patterns", style={"color": "#0f172a", "marginTop": "32px"}),
        html.Div(id="enriched-data-status", style={"color": "#64748b", "marginBottom": "12px"}),
        html.Div(
            style={"display": "grid", "gridTemplateColumns": "1fr 1fr", "gap": "20px"},
            children=[
                dcc.Graph(id="pickup-hour-chart"),
                dcc.Graph(id="weekday-chart"),
                dcc.Graph(id="duration-chart"),
            ],
        ),
    ],
)


def card(title: str, value: str):
    return html.Div(
        style={
            "backgroundColor": "#ffffff",
            "padding": "16px",
            "borderRadius": "10px",
            "boxShadow": "0 1px 3px rgba(0,0,0,0.08)",
        },
        children=[
            html.Div(title, style={"fontSize": "13px", "color": "#64748b"}),
            html.Div(value, style={"fontSize": "26px", "fontWeight": "700", "color": "#0f172a", "marginTop": "6px"}),
        ],
    )


@app.callback(
    Output("kpi-cards", "children"),
    Output("zones-bar-chart", "figure"),
    Output("payment-pie-chart", "figure"),
    Output("pickup-hour-chart", "figure"),
    Output("weekday-chart", "figure"),
    Output("duration-chart", "figure"),
    Output("enriched-data-status", "children"),
    Input("refresh-timer", "n_intervals"),
)
def update_dashboard(_):
    try:
        kpis = requests.get(f"{API_BASE_URL}/api/kpis", timeout=5).json()
        zones = requests.get(f"{API_BASE_URL}/api/top-zones?limit=10", timeout=5).json()
    except Exception:
        kpis, zones = {}, []

    cards = [
        card("Total Trips", f"{kpis.get('total_trips') or 0:,}"),
        card("Total Revenue", f"${kpis.get('total_revenue') or 0:,.2f}"),
        card("Avg Fare", f"${kpis.get('avg_fare') or 0:,.2f}"),
        card("Avg Distance", f"{kpis.get('avg_distance') or 0:.2f} mi"),
    ]

    zones_df = pd.DataFrame(zones)
    if not zones_df.empty:
        zones_df["pickup_zone"] = zones_df["pickup_zone"].astype(str)
        bar_fig = px.bar(
            zones_df,
            x="pickup_zone",
            y="total_trips",
            color="total_revenue",
            title="Top 10 Pickup Zones by Trip Volume",
            labels={"pickup_zone": "Pickup Location ID", "total_trips": "Trips", "total_revenue": "Revenue ($)"},
        )
        rev_fig = px.bar(
            zones_df,
            x="pickup_zone",
            y="avg_tip",
            title="Average Tip ($) by Top Pickup Zone",
            labels={"pickup_zone": "Pickup Location ID", "avg_tip": "Avg Tip ($)"},
        )
    else:
        bar_fig = px.bar(title="Waiting for trip data in Hive...")
        rev_fig = px.bar(title="Waiting for trip data in Hive...")

    try:
        response = requests.get(f"{API_BASE_URL}/api/january-trends", timeout=10)
        response.raise_for_status()
        trends = response.json()
    except requests.RequestException as error:
        unavailable = px.bar(title="January enriched data is unavailable")
        status = (
            "Run the Spark batch aggregation after Hive has January trip data. "
            f"API request failed: {error}"
        )
        return cards, bar_fig, rev_fig, unavailable, unavailable, unavailable, status

    hours_df = pd.DataFrame(trends["by_hour"])
    weekday_df = pd.DataFrame(trends["by_weekday"])
    dates_df = pd.DataFrame(trends["by_date"])

    hour_fig = (
        px.bar(hours_df, x="hour", y="trips", title="Pickup trips by hour")
        if not hours_df.empty
        else px.bar(title="No January pickup-hour data")
    )
    weekday_names = {
        1: "Sunday",
        2: "Monday",
        3: "Tuesday",
        4: "Wednesday",
        5: "Thursday",
        6: "Friday",
        7: "Saturday",
    }
    if not weekday_df.empty:
        weekday_df["weekday_name"] = weekday_df["weekday"].map(weekday_names)
        weekday_fig = px.bar(
            weekday_df,
            x="weekday_name",
            y="trips",
            category_orders={"weekday_name": list(weekday_names.values())},
            title="Pickup trips by weekday",
        )
    else:
        weekday_fig = px.bar(title="No January weekday data")

    duration_fig = (
        px.line(
            dates_df,
            x="pickup_date",
            y="avg_duration_min",
            markers=True,
            title="Average trip duration by pickup date",
            labels={"pickup_date": "Pickup date", "avg_duration_min": "Minutes"},
        )
        if not dates_df.empty
        else px.line(title="No January trip-duration data")
    )
    status = "Showing January 2024 enriched trips from Hive."
    return cards, bar_fig, rev_fig, hour_fig, weekday_fig, duration_fig, status


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
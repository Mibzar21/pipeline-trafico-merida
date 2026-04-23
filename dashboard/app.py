import os, warnings
import pandas as pd
import plotly.express as px
from dash import Dash, html, dcc, Input, Output
from influxdb_client import InfluxDBClient

# Ignorar advertencias de InfluxDB
warnings.filterwarnings("ignore")

# Configuración de variables de entorno
INFLUX_URL    = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN  = os.getenv("INFLUX_TOKEN", "admin-token-merida")
INFLUX_ORG    = os.getenv("INFLUX_ORG", "upy")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "traffic_db")

# Conexión a InfluxDB
client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
query_api = client.query_api()

app = Dash(__name__, title="Tráfico Mérida")

# Diseño de la interfaz
app.layout = html.Div(style={'backgroundColor': '#f9f9f9', 'fontFamily': 'sans-serif'}, children=[
    html.H1("Monitor de Tráfico — Mérida", style={'textAlign': 'center', 'padding': '20px'}),
    
    # Tarjetas de Indicadores (KPIs)
    html.Div(style={'display': 'flex', 'justifyContent': 'space-around', 'padding': '10px'}, children=[
        html.Div([html.H3("Vel. Promedio"), html.H2(id="kpi-speed", style={'color': '#2ecc71'})], className="card"),
        html.Div([html.H3("Vehículos Totales"), html.H2(id="kpi-vehicles", style={'color': '#3498db'})], className="card"),
        html.Div([html.H3("Alertas Activas"), html.H2(id="kpi-alerts", style={'color': '#e74c3c'})], className="card"),
    ]),

    # Mapa
    html.Div([
        dcc.Graph(id="traffic-map", style={'height': '500px'}),
    ], style={'padding': '20px'}),

    # Dropdown y Serie de Tiempo
    html.Div([
        dcc.Dropdown(id="dropdown-interseccion", placeholder="Selecciona una intersección..."),
        dcc.Graph(id="time-series"),
    ], style={'padding': '20px'}),

    dcc.Interval(id="interval-update", interval=3000, n_intervals=0)
])

# Lógica para actualizar el Mapa y KPIs
@app.callback(
    Output("traffic-map", "figure"),
    Output("kpi-speed", "children"),
    Output("kpi-vehicles", "children"),
    Output("kpi-alerts", "children"),
    Output("dropdown-interseccion", "options"),
    Input("interval-update", "n_intervals")
)
def update_visuals(n):
    # Query corregida: sin espacios extraños ni comentarios internos
    query = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -1h)
      |> filter(fn: (r) => r._measurement == "traffic_measurement")
      |> last()
      |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
    '''
    try:
        df = query_api.query_data_frame(query)
    except Exception as e:
        print(f"[DASH] Error en Query Mapa: {e}")
        df = pd.DataFrame()
    
    if df.empty:
        # Centro por defecto: Monumento a la Patria
        fig_map = px.scatter_mapbox(lat=[20.9892], lon=[-89.6166], zoom=11, mapbox_style="carto-positron")
        fig_map.update_layout(margin={"r":0,"t":0,"l":0,"b":0})
        return fig_map, "0.0 km/h", "0", "0", []

    # 1. Crear Mapa
    fig_map = px.scatter_mapbox(
        df, lat="lat", lon="lon", color="congestion",
        size="vehicles", hover_name="source_name",
        color_discrete_map={"bajo": "green", "medio": "orange", "alto": "red"},
        zoom=11, mapbox_style="carto-positron"
    )
    fig_map.update_layout(margin={"r":0,"t":0,"l":0,"b":0})

    # 2. Calcular KPIs
    avg_speed = f"{df['speed'].mean():.1f} km/h"
    total_veh = f"{df['vehicles'].sum()}"
    active_alerts = f"{df['alert'].sum()}"
    
    # Opciones para el dropdown basadas en los datos actuales
    options = [{"label": str(r["source_name"]), "value": str(r["source_id"])} for _, r in df.iterrows()]

    return fig_map, avg_speed, total_veh, active_alerts, options

# Lógica para la Serie de Tiempo
@app.callback(
    Output("time-series", "figure"),
    Input("dropdown-interseccion", "value"),
    Input("interval-update", "n_intervals")
)
def update_time_series(selected_id, n):
    if not selected_id:
        return px.line(title="Selecciona una intersección para ver el historial")
    
    # Query corregida para historial
    query = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -15m)
      |> filter(fn: (r) => r._measurement == "traffic_measurement")
      |> filter(fn: (r) => r.source_id == "{selected_id}")
      |> filter(fn: (r) => r._field == "speed")
      |> aggregateWindow(every: 10s, fn: mean, createEmpty: false)
    '''
    try:
        df = query_api.query_data_frame(query)
    except Exception as e:
        print(f"[DASH] Error en Query Serie: {e}")
        df = pd.DataFrame()

    if df.empty:
        return px.line(title="Sin datos históricos disponibles")
    
    return px.line(df, x="_time", y="_value", 
                  title=f"Velocidad en tiempo real — ID: {selected_id}",
                  labels={"_time": "Tiempo", "_value": "Velocidad (km/h)"})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
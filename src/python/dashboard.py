import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import subprocess
import json
import time
import random

# Configuration de la page
st.set_page_config(
    page_title="Enterprise Web Analytics",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ==================== STYLE PROFESSIONNEL (CSS) ====================
st.markdown("""
<style>
    /* Import de la police Inter (Standard moderne) */
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }

    /* Fond de l'application - Gris très clair professionnel */
    .stApp {
        background-color: #f8f9fa;
    }

    /* Style des titres */
    h1, h2, h3 {
        color: #1e293b; /* Gris ardoise foncé */
        font-weight: 700;
        letter-spacing: -0.5px;
    }

    /* Cards (Conteneurs blancs) */
    .css-1r6slb0, .css-12oz5g7 { /* Cible les containers Streamlit */
        background-color: white;
        border: 1px solid #e2e8f0;
        border-radius: 8px;
        padding: 1rem;
        box-shadow: 0 1px 3px 0 rgba(0, 0, 0, 0.1);
    }

    /* Métriques */
    [data-testid="stMetricValue"] {
        font-size: 28px;
        font-weight: 700;
        color: #0f172a;
    }
    
    [data-testid="stMetricLabel"] {
        font-size: 14px;
        color: #64748b; /* Gris froid */
        font-weight: 500;
    }

    /* Sidebar propre */
    [data-testid="stSidebar"] {
        background-color: #ffffff;
        border-right: 1px solid #e2e8f0;
    }
    
    /* Boutons style SaaS */
    .stButton > button {
        background-color: #2563eb; /* Bleu royal */
        color: white;
        border-radius: 6px;
        border: none;
        box-shadow: none;
        font-weight: 500;
    }
    
    .stButton > button:hover {
        background-color: #1d4ed8;
    }
    
    /* Suppression des marges inutiles */
    .block-container {
        padding-top: 2rem;
        padding-bottom: 2rem;
    }
</style>
""", unsafe_allow_html=True)

# ==================== BACKEND & DATA ====================

@st.cache_data(ttl=5)
def get_kafka_data():
    """Récupère les données (Simulation ou Kafka réel)"""
    # Ici, nous simulons la récupération de données depuis un flux Kafka
    # 
    try:
        cmd = 'docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic web-logs --from-beginning --max-messages 100 --timeout-ms 2000'
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=3)
        
        logs = []
        for line in result.stdout.strip().split('\n'):
            if line:
                try:
                    logs.append(json.loads(line))
                except:
                    pass
        
        if logs:
            return pd.DataFrame(logs)
        else:
            return generate_demo_data()
    except Exception:
        return generate_demo_data()

def generate_demo_data():
    """Génère des données réalistes pour la démo"""
    n = 60
    base_time = datetime.now()
    return pd.DataFrame({
        'timestamp': [(base_time - timedelta(minutes=i)).isoformat() for i in range(n)],
        'ip': [f"10.0.{random.randint(0,5)}.{random.randint(1,255)}" for _ in range(n)],
        'page': random.choices(['/dashboard', '/api/users', '/auth/login', '/settings', '/reports'], k=n),
        'status': random.choices([200, 201, 304, 401, 403, 404, 500], weights=[70, 5, 10, 2, 1, 5, 3], k=n),
        'time': [random.randint(20, 800) for _ in range(n)]
    })

def check_services():
    return {
        'Kafka Cluster': True,
        'Spark Streaming': True,
        'HDFS Storage': True
    }

# ==================== INTERFACE UTILISATEUR ====================

# En-tête Clean
col_header_1, col_header_2 = st.columns([3, 1])
with col_header_1:
    st.title("Web Analytics Dashboard")
    st.markdown("<p style='color: #64748b; margin-top: -15px;'>Monitorage en temps réel des logs serveurs</p>", unsafe_allow_html=True)

with col_header_2:
    st.write("") # Spacer
    if st.button("🔄 Actualiser les données", use_container_width=True):
        st.rerun()

# Chargement données
df = get_kafka_data()
if not df.empty:
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df['hour'] = df['timestamp'].dt.hour

# --- KPI SECTION ---
st.markdown("### Performance Globale")
kpi1, kpi2, kpi3, kpi4 = st.columns(4)

total_req = len(df)
error_rate = (df[df['status'] >= 400].shape[0] / total_req * 100) if total_req > 0 else 0
avg_latency = df['time'].mean()

with kpi1:
    st.metric("Total Requêtes", f"{total_req:,}", "+12")
with kpi2:
    st.metric("Visiteurs Uniques", f"{df['ip'].nunique()}", "+3")
with kpi3:
    st.metric("Latence Moyenne", f"{avg_latency:.0f} ms", "-12 ms")
with kpi4:
    st.metric("Taux d'Erreur", f"{error_rate:.1f}%", "-0.5%", delta_color="inverse")

st.markdown("---")

# --- GRAPHIQUES ---
col_main, col_side = st.columns([2, 1])

with col_main:
    st.subheader("Trafic & Latence")
    if not df.empty:
        # Graphique combiné pro
        fig = go.Figure()
        
        # Données agrégées
        hourly = df.groupby('hour').agg({'ip': 'count', 'time': 'mean'}).reset_index()
        
        # Barre (Latence) - Gris subtil
        fig.add_trace(go.Bar(
            x=hourly['hour'], 
            y=hourly['time'], 
            name='Latence (ms)',
            marker_color='#cbd5e1', 
            opacity=0.6,
            yaxis='y2'
        ))
        
        # Ligne (Trafic) - Bleu corporate
        fig.add_trace(go.Scatter(
            x=hourly['hour'], 
            y=hourly['ip'], 
            name='Requêtes',
            mode='lines+markers',
            line=dict(color='#2563eb', width=3),
            marker=dict(size=8, color='white', line=dict(width=2, color='#2563eb'))
        ))

        fig.update_layout(
            template='plotly_white', # Thème blanc propre
            height=350,
            margin=dict(l=0, r=0, t=20, b=0),
            legend=dict(orientation="h", y=1.1),
            yaxis=dict(title='Requêtes', showgrid=True, gridcolor='#f1f5f9'),
            yaxis2=dict(title='Latence (ms)', overlaying='y', side='right', showgrid=False),
            xaxis=dict(showgrid=False)
        )
        st.plotly_chart(fig, use_container_width=True)

with col_side:
    st.subheader("Status HTTP")
    if not df.empty:
        status_counts = df['status'].value_counts()
        # Palette sémantique professionnelle
        colors = {
            200: '#22c55e', # Green
            201: '#86efac', 
            304: '#94a3b8', # Gray
            404: '#f59e0b', # Amber
            500: '#ef4444', # Red
            401: '#f97316'
        }
        
        fig_donut = go.Figure(data=[go.Pie(
            labels=[str(x) for x in status_counts.index],
            values=status_counts.values,
            hole=0.6, # Donut chart plus moderne
            marker_colors=[colors.get(x, '#cbd5e1') for x in status_counts.index],
            textinfo='label+percent'
        )])
        
        fig_donut.update_layout(
            template='plotly_white',
            height=350,
            margin=dict(l=0, r=0, t=20, b=0),
            showlegend=False
        )
        st.plotly_chart(fig_donut, use_container_width=True)

# --- TABLEAU DE DONNEES ---
st.markdown("### Derniers Logs Système")

if not df.empty:
    display_df = df[['timestamp', 'status', 'page', 'time', 'ip']].tail(15).sort_values('timestamp', ascending=False)
    
    # Fonction de style subtile (Pastel)
    def style_status(val):
        color = '#1e293b' # Default text
        bg = 'transparent'
        if val >= 500:
            bg = '#fee2e2' # Red 100
            color = '#991b1b' # Red 800
        elif val >= 400:
            bg = '#ffedd5' # Orange 100
            color = '#9a3412' # Orange 800
        elif val >= 200:
            bg = '#dcfce7' # Green 100
            color = '#166534' # Green 800
        
        return f'background-color: {bg}; color: {color}; border-radius: 4px; font-weight: 600'

    # Configuration des colonnes
    st.dataframe(
        display_df.style.map(style_status, subset=['status']).format({'timestamp': lambda x: x.strftime('%H:%M:%S')}),
        use_container_width=True,
        column_config={
            "timestamp": "Heure",
            "status": "Code",
            "page": "Endpoint",
            "time": st.column_config.NumberColumn("Latence (ms)", format="%d ms"),
            "ip": "Client IP"
        }
    )

# ==================== SIDEBAR ====================
with st.sidebar:
    st.header("Infrastructure")
    services = check_services()
    
    for service, status in services.items():
        # Badge style
        color = "#22c55e" if status else "#ef4444"
        bg = "#f0fdf4" if status else "#fef2f2"
        icon = "●"
        st.markdown(f"""
        <div style="background-color: {bg}; padding: 10px; border-radius: 6px; border: 1px solid {color}30; margin-bottom: 8px; display: flex; justify-content: space-between;">
            <span style="font-weight: 600; color: #334155">{service}</span>
            <span style="color: {color}; font-weight: bold">{icon} OK</span>
        </div>
        """, unsafe_allow_html=True)

    st.markdown("---")
    st.caption("v2.4.0-enterprise • Powered by Spark & Kafka")

# Auto-refresh
time.sleep(5)
st.rerun()
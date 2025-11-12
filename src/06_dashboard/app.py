"""
06_dashboard/app.py
===================
Dashboard Streamlit pour visualisation temps réel des détections de fraude
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import sqlite3
from pathlib import Path
import yaml
from datetime import datetime, timedelta
import time

# Configuration de la page
st.set_page_config(
    page_title="Détection de Fraudes - PME Maroc",
    page_icon="🚨",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Chargement de la configuration
PROJECT_ROOT = Path(__file__).parent.parent.parent
CONFIG_FILE = PROJECT_ROOT / "config" / "config.yaml"

with open(CONFIG_FILE) as f:
    config = yaml.safe_load(f)

DB_PATH = PROJECT_ROOT / config['paths']['database']


# ===== FONCTIONS DE CONNEXION BASE DE DONNÉES =====

@st.cache_resource
def get_database_connection():
    """Connexion à la base de données SQLite"""
    return sqlite3.connect(DB_PATH, check_same_thread=False)


def load_transactions(limit=1000):
    """Charge les dernières transactions"""
    conn = get_database_connection()
    query = f"""
        SELECT 
            t.transaction_id,
            t.timestamp,
            t.type,
            t.amount,
            t.nameOrig,
            t.nameDest,
            t.is_fraud_actual,
            fp.fraud_probability,
            fp.is_fraud_predicted,
            fp.prediction_timestamp
        FROM transactions t
        LEFT JOIN fraud_predictions fp ON t.transaction_id = fp.transaction_id
        ORDER BY t.timestamp DESC
        LIMIT {limit}
    """
    df = pd.read_sql_query(query, conn)
    return df


def load_alerts(limit=100):
    """Charge les alertes récentes"""
    conn = get_database_connection()
    query = f"""
        SELECT 
            a.transaction_id,
            a.alert_type,
            a.severity,
            a.description,
            a.created_at,
            a.is_resolved,
            t.amount,
            t.type
        FROM alerts a
        LEFT JOIN transactions t ON a.transaction_id = t.transaction_id
        ORDER BY a.created_at DESC
        LIMIT {limit}
    """
    df = pd.read_sql_query(query, conn)
    return df


def load_statistics():
    """Calcule les statistiques en temps réel"""
    conn = get_database_connection()
    
    # Stats globales
    stats = {}
    
    # Total transactions
    cursor = conn.execute("SELECT COUNT(*) FROM transactions")
    stats['total_transactions'] = cursor.fetchone()[0]
    
    # Fraudes détectées
    cursor = conn.execute("SELECT COUNT(*) FROM fraud_predictions WHERE is_fraud_predicted = 1")
    stats['frauds_detected'] = cursor.fetchone()[0]
    
    # Vraies fraudes
    cursor = conn.execute("SELECT COUNT(*) FROM transactions WHERE is_fraud_actual = 1")
    stats['actual_frauds'] = cursor.fetchone()[0]
    
    # Alertes non résolues
    cursor = conn.execute("SELECT COUNT(*) FROM alerts WHERE is_resolved = 0")
    stats['unresolved_alerts'] = cursor.fetchone()[0]
    
    # Montant total des transactions
    cursor = conn.execute("SELECT SUM(amount) FROM transactions")
    result = cursor.fetchone()[0]
    stats['total_amount'] = result if result else 0
    
    # Montant des fraudes détectées
    cursor = conn.execute("""
        SELECT SUM(t.amount) 
        FROM transactions t
        JOIN fraud_predictions fp ON t.transaction_id = fp.transaction_id
        WHERE fp.is_fraud_predicted = 1
    """)
    result = cursor.fetchone()[0]
    stats['fraud_amount'] = result if result else 0
    
    return stats


# ===== INTERFACE STREAMLIT =====

def main():
    """Application principale"""
    
    # Titre et logo
    st.title("🚨 Système de Détection de Fraudes Financières")
    st.markdown("### Pour les PME Marocaines 🇲🇦")
    st.markdown("---")
    
    # Sidebar
    with st.sidebar:
        st.header("⚙️ Paramètres")
        
        # Intervalle de rafraîchissement
        refresh_interval = st.slider(
            "Intervalle de rafraîchissement (secondes)",
            min_value=1,
            max_value=10,
            value=config['dashboard']['refresh_interval']
        )
        
        # Nombre de transactions à afficher
        max_transactions = st.slider(
            "Nombre de transactions à afficher",
            min_value=10,
            max_value=1000,
            value=config['dashboard']['max_transactions_display']
        )
        
        # Seuil d'alerte
        alert_threshold = st.slider(
            "Seuil de probabilité d'alerte",
            min_value=0.0,
            max_value=1.0,
            value=config['dashboard']['alert_threshold'],
            step=0.05
        )
        
        st.markdown("---")
        
        # Bouton de rafraîchissement manuel
        if st.button("🔄 Rafraîchir maintenant"):
            st.rerun()
        
        # Auto-refresh
        st.markdown(f"**Auto-refresh**: Toutes les {refresh_interval}s")
    
    # Charger les données
    df_transactions = load_transactions(max_transactions)
    df_alerts = load_alerts(100)
    stats = load_statistics()
    
    # ===== MÉTRIQUES PRINCIPALES =====
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric(
            label="📊 Total Transactions",
            value=f"{stats['total_transactions']:,}",
            delta=None
        )
    
    with col2:
        fraud_rate = (stats['frauds_detected'] / max(stats['total_transactions'], 1)) * 100
        st.metric(
            label="🚨 Fraudes Détectées",
            value=f"{stats['frauds_detected']:,}",
            delta=f"{fraud_rate:.2f}%"
        )
    
    with col3:
        st.metric(
            label="⚠️ Alertes Non Résolues",
            value=f"{stats['unresolved_alerts']:,}",
            delta=None
        )
    
    with col4:
        fraud_amount_percent = (stats['fraud_amount'] / max(stats['total_amount'], 1)) * 100
        st.metric(
            label="💰 Montant Frauduleux",
            value=f"{stats['fraud_amount']:,.0f} MAD",
            delta=f"{fraud_amount_percent:.2f}%"
        )
    
    st.markdown("---")
    
    # ===== ONGLETS =====
    tab1, tab2, tab3, tab4 = st.tabs(["📊 Vue d'ensemble", "📋 Transactions", "🚨 Alertes", "📈 Analytics"])
    
    # --- ONGLET 1: VUE D'ENSEMBLE ---
    with tab1:
        if len(df_transactions) > 0:
            col1, col2 = st.columns(2)
            
            # Graphique: Distribution des types de transactions
            with col1:
                st.subheader("📊 Types de Transactions")
                type_counts = df_transactions['type'].value_counts()
                fig = px.pie(
                    values=type_counts.values,
                    names=type_counts.index,
                    hole=0.4,
                    color_discrete_sequence=px.colors.qualitative.Set3
                )
                st.plotly_chart(fig, use_container_width=True)
            
            # Graphique: Fraudes détectées vs réelles
            with col2:
                st.subheader("🎯 Précision du Modèle")
                
                confusion_data = pd.DataFrame({
                    'Catégorie': ['Vraies Fraudes', 'Fraudes Détectées', 'Faux Positifs', 'Faux Négatifs'],
                    'Nombre': [
                        stats['actual_frauds'],
                        stats['frauds_detected'],
                        max(0, stats['frauds_detected'] - stats['actual_frauds']),
                        max(0, stats['actual_frauds'] - stats['frauds_detected'])
                    ]
                })
                
                fig = px.bar(
                    confusion_data,
                    x='Catégorie',
                    y='Nombre',
                    color='Catégorie',
                    color_discrete_sequence=px.colors.qualitative.Bold
                )
                st.plotly_chart(fig, use_container_width=True)
            
            # Timeline des transactions
            st.subheader("⏱️ Timeline des Transactions")
            
            if 'timestamp' in df_transactions.columns:
                df_transactions['timestamp'] = pd.to_datetime(df_transactions['timestamp'])
                df_transactions = df_transactions.sort_values('timestamp')
                
                # Couleur selon fraude
                df_transactions['color'] = df_transactions['is_fraud_predicted'].apply(
                    lambda x: 'Fraude' if x == 1 else 'Normal'
                )
                
                fig = px.scatter(
                    df_transactions.head(100),
                    x='timestamp',
                    y='amount',
                    color='color',
                    size='fraud_probability',
                    hover_data=['transaction_id', 'type'],
                    color_discrete_map={'Fraude': 'red', 'Normal': 'green'}
                )
                fig.update_layout(height=400)
                st.plotly_chart(fig, use_container_width=True)
        
        else:
            st.info("⏳ Aucune transaction pour le moment. Le streaming va bientôt commencer...")
    
    # --- ONGLET 2: TRANSACTIONS ---
    with tab2:
        st.subheader("📋 Dernières Transactions")
        
        if len(df_transactions) > 0:
            # Filtres
            col1, col2, col3 = st.columns(3)
            
            with col1:
                filter_type = st.multiselect(
                    "Type de transaction",
                    options=df_transactions['type'].unique(),
                    default=df_transactions['type'].unique()
                )
            
            with col2:
                filter_fraud = st.selectbox(
                    "Fraude prédite",
                    options=['Toutes', 'Fraudes uniquement', 'Normales uniquement']
                )
            
            with col3:
                min_amount = st.number_input(
                    "Montant minimum (MAD)",
                    min_value=0.0,
                    value=0.0
                )
            
            # Appliquer les filtres
            df_filtered = df_transactions.copy()
            df_filtered = df_filtered[df_filtered['type'].isin(filter_type)]
            df_filtered = df_filtered[df_filtered['amount'] >= min_amount]
            
            if filter_fraud == 'Fraudes uniquement':
                df_filtered = df_filtered[df_filtered['is_fraud_predicted'] == 1]
            elif filter_fraud == 'Normales uniquement':
                df_filtered = df_filtered[df_filtered['is_fraud_predicted'] == 0]
            
            # Colorer les lignes selon fraude
            def highlight_fraud(row):
                if row['is_fraud_predicted'] == 1:
                    return ['background-color: #ffcccc'] * len(row)
                return [''] * len(row)
            
            # Afficher le tableau
            st.dataframe(
                df_filtered[[
                    'transaction_id', 'timestamp', 'type', 'amount',
                    'fraud_probability', 'is_fraud_predicted'
                ]].style.apply(highlight_fraud, axis=1),
                use_container_width=True,
                height=400
            )
            
            st.info(f"📊 {len(df_filtered):,} transactions affichées")
        
        else:
            st.info("⏳ Aucune transaction pour le moment.")
    
    # --- ONGLET 3: ALERTES ---
    with tab3:
        st.subheader("🚨 Alertes de Fraude")
        
        if len(df_alerts) > 0:
            # Filtrer par sévérité
            severity_filter = st.multiselect(
                "Sévérité",
                options=df_alerts['severity'].unique(),
                default=df_alerts['severity'].unique()
            )
            
            df_alerts_filtered = df_alerts[df_alerts['severity'].isin(severity_filter)]
            
            # Afficher les alertes
            for _, alert in df_alerts_filtered.head(20).iterrows():
                severity_emoji = "🔴" if alert['severity'] == "HIGH" else "🟡"
                
                with st.container():
                    col1, col2, col3 = st.columns([1, 3, 1])
                    
                    with col1:
                        st.markdown(f"## {severity_emoji}")
                    
                    with col2:
                        st.markdown(f"**Transaction**: `{alert['transaction_id']}`")
                        st.markdown(f"**Type**: {alert['type']} | **Montant**: {alert['amount']:.2f} MAD")
                        st.markdown(f"**Description**: {alert['description']}")
                        st.caption(f"📅 {alert['created_at']}")
                    
                    with col3:
                        if st.button("✅ Résoudre", key=f"resolve_{alert['transaction_id']}"):
                            # Marquer comme résolu
                            conn = get_database_connection()
                            conn.execute(
                                "UPDATE alerts SET is_resolved = 1 WHERE transaction_id = ?",
                                (alert['transaction_id'],)
                            )
                            conn.commit()
                            st.rerun()
                    
                    st.markdown("---")
        
        else:
            st.success("✅ Aucune alerte pour le moment. Tout va bien!")
    
    # --- ONGLET 4: ANALYTICS ---
    with tab4:
        st.subheader("📈 Analyses Avancées")
        
        if len(df_transactions) > 0:
            col1, col2 = st.columns(2)
            
            # Distribution des montants
            with col1:
                st.markdown("### 💵 Distribution des Montants")
                fig = px.histogram(
                    df_transactions,
                    x='amount',
                    nbins=50,
                    color='is_fraud_predicted',
                    color_discrete_map={0: 'green', 1: 'red'},
                    labels={'is_fraud_predicted': 'Fraude'}
                )
                st.plotly_chart(fig, use_container_width=True)
            
            # Distribution des probabilités
            with col2:
                st.markdown("### 🎲 Distribution des Probabilités de Fraude")
                fig = px.histogram(
                    df_transactions,
                    x='fraud_probability',
                    nbins=50,
                    color_discrete_sequence=['#636EFA']
                )
                fig.add_vline(x=alert_threshold, line_dash="dash", line_color="red")
                st.plotly_chart(fig, use_container_width=True)
            
            # Heatmap par type et heure
            st.markdown("### 🔥 Heatmap: Transactions par Type et Heure")
            
            if 'timestamp' in df_transactions.columns:
                df_transactions['hour'] = pd.to_datetime(df_transactions['timestamp']).dt.hour
                heatmap_data = df_transactions.groupby(['type', 'hour']).size().reset_index(name='count')
                heatmap_pivot = heatmap_data.pivot(index='type', columns='hour', values='count').fillna(0)
                
                fig = px.imshow(
                    heatmap_pivot,
                    labels=dict(x="Heure", y="Type", color="Nombre"),
                    color_continuous_scale='Reds'
                )
                st.plotly_chart(fig, use_container_width=True)
    
    # Auto-refresh
    time.sleep(refresh_interval)
    st.rerun()


if __name__ == "__main__":
    main()
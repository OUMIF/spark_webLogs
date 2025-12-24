import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import warnings
warnings.filterwarnings('ignore')

# Configuration
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("husl")

print("🎨 Génération des visualisations depuis CSV")
print("=" * 60)

# 1. Trafic horaire
print("\n📊 Graphique 1/4 : Trafic horaire...")
try:
    df_hourly = pd.read_csv('hourly_traffic.csv')
    
    plt.figure(figsize=(12, 6))
    plt.bar(df_hourly['hour'], df_hourly['count'], color='steelblue', alpha=0.7)
    plt.xlabel('Heure de la journée', fontsize=12)
    plt.ylabel('Nombre de requêtes', fontsize=12)
    plt.title('Trafic Horaire', fontsize=14, fontweight='bold')
    plt.xticks(range(24))
    plt.grid(axis='y', alpha=0.3)
    plt.tight_layout()
    plt.savefig('viz_hourly_traffic.png', dpi=300)
    plt.close()
    print("✅ viz_hourly_traffic.png")
except Exception as e:
    print(f"⚠️  Erreur : {e}")

# 2. Top pages
print("\n📊 Graphique 2/4 : Top pages...")
try:
    df_pages = pd.read_csv('top_pages.csv')
    
    plt.figure(figsize=(12, 8))
    plt.barh(df_pages['page'][:10], df_pages['hits'][:10], color='coral')
    plt.xlabel('Nombre de visites', fontsize=12)
    plt.ylabel('Page', fontsize=12)
    plt.title('Top 10 Pages les Plus Visitées', fontsize=14, fontweight='bold')
    plt.gca().invert_yaxis()
    plt.tight_layout()
    plt.savefig('viz_top_pages.png', dpi=300)
    plt.close()
    print("✅ viz_top_pages.png")
except Exception as e:
    print(f"⚠️  Erreur : {e}")

# 3. Status codes
print("\n📊 Graphique 3/4 : Codes HTTP...")
try:
    df_status = pd.read_csv('status_codes.csv')
    
    colors_map = {200: 'green', 404: 'orange', 500: 'red', 301: 'blue'}
    colors = [colors_map.get(code, 'gray') for code in df_status['status_code']]
    
    plt.figure(figsize=(10, 6))
    plt.bar(df_status['status_code'].astype(str), df_status['count'], 
           color=colors, alpha=0.7)
    plt.xlabel('Code HTTP', fontsize=12)
    plt.ylabel('Nombre de requêtes', fontsize=12)
    plt.title('Distribution des Codes de Statut HTTP', fontsize=14, fontweight='bold')
    plt.xticks(rotation=45)
    
    # Ajouter le pourcentage
    total = df_status['count'].sum()
    for i, (code, count) in enumerate(zip(df_status['status_code'], df_status['count'])):
        pct = count * 100 / total
        plt.text(i, count, f'{pct:.1f}%', ha='center', va='bottom')
    
    plt.tight_layout()
    plt.savefig('viz_status_codes.png', dpi=300)
    plt.close()
    print("✅ viz_status_codes.png")
except Exception as e:
    print(f"⚠️  Erreur : {e}")

# 4. Response times
print("\n📊 Graphique 4/4 : Temps de réponse...")
try:
    df_response = pd.read_csv('response_times.csv')
    
    fig, ax = plt.subplots(figsize=(12, 8))
    
    x = range(len(df_response['page'][:10]))
    
    # Barres avec barres d'erreur
    ax.barh(x, df_response['avg_time'][:10], 
           xerr=[df_response['avg_time'][:10] - df_response['min_time'][:10],
                 df_response['max_time'][:10] - df_response['avg_time'][:10]],
           color='skyblue', alpha=0.7, capsize=5)
    
    ax.set_yticks(x)
    ax.set_yticklabels(df_response['page'][:10])
    ax.set_xlabel('Temps de réponse (ms)', fontsize=12)
    ax.set_ylabel('Page', fontsize=12)
    ax.set_title('Temps de Réponse Moyen par Page (avec min/max)', 
                fontsize=14, fontweight='bold')
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig('viz_response_times.png', dpi=300)
    plt.close()
    print("✅ viz_response_times.png")
except Exception as e:
    print(f"⚠️  Erreur : {e}")

# 5. Graphique combo (si assez de données)
print("\n📊 Graphique 5/5 : Vue d'ensemble...")
try:
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    fig.suptitle('Dashboard Complet - Analyse des Logs Web', 
                fontsize=16, fontweight='bold')
    
    # Hourly traffic
    df_hourly = pd.read_csv('hourly_traffic.csv')
    axes[0, 0].bar(df_hourly['hour'], df_hourly['count'], 
                  color='steelblue', alpha=0.7)
    axes[0, 0].set_title('Trafic Horaire')
    axes[0, 0].set_xlabel('Heure')
    axes[0, 0].set_ylabel('Requêtes')
    axes[0, 0].grid(axis='y', alpha=0.3)
    
    # Top pages
    df_pages = pd.read_csv('top_pages.csv')
    axes[0, 1].barh(df_pages['page'][:8], df_pages['hits'][:8], color='coral')
    axes[0, 1].set_title('Top 8 Pages')
    axes[0, 1].set_xlabel('Visites')
    axes[0, 1].invert_yaxis()
    
    # Status codes (pie chart)
    df_status = pd.read_csv('status_codes.csv')
    colors_pie = [colors_map.get(code, 'gray') for code in df_status['status_code']]
    axes[1, 0].pie(df_status['count'], 
                  labels=[f"HTTP {code}" for code in df_status['status_code']], 
                  colors=colors_pie, autopct='%1.1f%%', startangle=90)
    axes[1, 0].set_title('Distribution des Codes HTTP')
    
    # Response times (top 8)
    df_response = pd.read_csv('response_times.csv')
    axes[1, 1].barh(df_response['page'][:8], df_response['avg_time'][:8], 
                   color='skyblue')
    axes[1, 1].set_title('Temps de Réponse (Top 8)')
    axes[1, 1].set_xlabel('Temps moyen (ms)')
    axes[1, 1].invert_yaxis()
    
    plt.tight_layout()
    plt.savefig('viz_dashboard_complete.png', dpi=300, bbox_inches='tight')
    plt.close()
    print("✅ viz_dashboard_complete.png")
except Exception as e:
    print(f"⚠️  Erreur : {e}")

print("\n" + "=" * 60)
print("✅ Visualisations générées avec succès !")
print("\n📁 Fichiers créés :")
print("   - viz_hourly_traffic.png")
print("   - viz_top_pages.png")
print("   - viz_status_codes.png")
print("   - viz_response_times.png")
print("   - viz_dashboard_complete.png")
print("=" * 60)
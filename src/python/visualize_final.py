import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
import warnings

# Ignorer les avertissements de formatage
warnings.filterwarnings('ignore')

# Configuration visuelle
plt.style.use('ggplot') # Style propre et standard
sns.set_palette("husl")

def generate_visualizations():
    print("🎨 Génération des visualisations depuis les fichiers CSV")
    print("=" * 60)

    # Liste des fichiers attendus
    files = {
        'hourly': 'hourly_traffic.csv',
        'pages': 'top_pages.csv',
        'status': 'status_codes.csv',
        'response': 'response_times.csv'
    }

    # Vérification et chargement des données
    data = {}
    for key, filename in files.items():
        if os.path.exists(filename):
            data[key] = pd.read_csv(filename)
            print(f"📖 Chargé : {filename}")
        else:
            print(f"⚠️  Fichier non trouvé : {filename} (Passage au suivant)")

    if not data:
        print("\n❌ Aucun fichier CSV trouvé. Vérifiez que votre job Spark a bien généré les données.")
        return

    # 1. Graphique : Trafic horaire
    if 'hourly' in data:
        print("\n📊 Création : Trafic horaire...")
        plt.figure(figsize=(12, 6))
        sns.barplot(x='hour', y='count', data=data['hourly'], color='steelblue')
        plt.title('Trafic Horaire (Nombre de requêtes)', fontsize=14, fontweight='bold')
        plt.xlabel('Heure')
        plt.ylabel('Requêtes')
        plt.tight_layout()
        plt.savefig('viz_hourly_traffic.png')
        plt.close()

    # 2. Graphique : Top 10 Pages
    if 'pages' in data:
        print("📊 Création : Top pages...")
        plt.figure(figsize=(12, 8))
        top_10 = data['pages'].head(10)
        sns.barplot(x='hits', y='page', data=top_10, palette='viridis')
        plt.title('Top 10 Pages les Plus Visitées', fontsize=14, fontweight='bold')
        plt.tight_layout()
        plt.savefig('viz_top_pages.png')
        plt.close()

    # 3. Graphique : Codes HTTP (Pie Chart)
    if 'status' in data:
        print("📊 Création : Codes HTTP...")
        plt.figure(figsize=(8, 8))
        plt.pie(data['status']['count'], labels=data['status']['status_code'], autopct='%1.1f%%', startangle=140)
        plt.title('Répartition des Codes de Statut HTTP', fontsize=14, fontweight='bold')
        plt.savefig('viz_status_codes.png')
        plt.close()

    # 4. Dashboard Complet (2x2)
    print("\n✨ Création du Dashboard global...")
    try:
        fig, axes = plt.subplots(2, 2, figsize=(18, 12))
        fig.suptitle('Tableau de Bord - Analyse des Logs Web', fontsize=20, fontweight='bold')

        # Top gauche : Trafic
        if 'hourly' in data:
            axes[0, 0].bar(data['hourly']['hour'], data['hourly']['count'], color='skyblue')
            axes[0, 0].set_title('Trafic par Heure')

        # Top droite : Pages
        if 'pages' in data:
            axes[0, 1].barh(data['pages']['page'].head(8), data['pages']['hits'].head(8), color='salmon')
            axes[0, 1].set_title('Top 8 Pages')
            axes[0, 1].invert_yaxis()

        # Bas gauche : Status
        if 'status' in data:
            axes[1, 0].pie(data['status']['count'], labels=data['status']['status_code'], autopct='%1.1f%%')
            axes[1, 0].set_title('Codes HTTP')

        # Bas droite : Temps de réponse
        if 'response' in data:
            axes[1, 1].plot(data['response']['page'].head(10), data['response']['avg_time'].head(10), marker='o', color='green')
            axes[1, 1].tick_params(axis='x', rotation=45)
            axes[1, 1].set_title('Temps de réponse moyen (ms)')

        plt.tight_layout(rect=[0, 0.03, 1, 0.95])
        plt.savefig('viz_dashboard_complete.png', dpi=300)
        plt.close()
        print("✅ viz_dashboard_complete.png généré !")

    except Exception as e:
        print(f"⚠️ Erreur lors du dashboard : {e}")

    print("\n" + "=" * 60)
    print("🚀 TERMINÉ ! Vérifiez vos fichiers .png dans le dossier.")

if __name__ == "__main__":
    generate_visualizations()
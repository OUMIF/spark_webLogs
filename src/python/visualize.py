import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from pyhive import hive
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings('ignore')

# Configuration
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("husl")

class WebLogsVisualizer:
    """Classe pour visualiser les données des logs web"""
    
    def __init__(self, host='localhost', port=10000, database='web_analytics'):
        """Initialise la connexion à Hive"""
        self.conn = hive.Connection(
            host=host,
            port=port,
            database=database,
            auth='NONE'
        )
        self.cursor = self.conn.cursor()
        print("✅ Connexion à Hive établie")
    
    def fetch_data(self, query):
        """Exécute une requête et retourne un DataFrame"""
        self.cursor.execute(query)
        columns = [desc[0] for desc in self.cursor.description]
        data = self.cursor.fetchall()
        return pd.DataFrame(data, columns=columns)
    
    def plot_hourly_traffic(self, date=None):
        """Graphique du trafic par heure"""
        if date is None:
            date = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        
        query = f"""
            SELECT hour, COUNT(*) as requests
            FROM web_logs
            WHERE date = '{date}'
            GROUP BY hour
            ORDER BY hour
        """
        
        df = self.fetch_data(query)
        
        plt.figure(figsize=(12, 6))
        plt.bar(df['hour'], df['requests'], color='steelblue', alpha=0.7)
        plt.xlabel('Heure de la journée', fontsize=12)
        plt.ylabel('Nombre de requêtes', fontsize=12)
        plt.title(f'Trafic horaire - {date}', fontsize=14, fontweight='bold')
        plt.xticks(range(24))
        plt.grid(axis='y', alpha=0.3)
        plt.tight_layout()
        plt.savefig(f'hourly_traffic_{date}.png', dpi=300)
        print(f"📊 Graphique sauvegardé : hourly_traffic_{date}.png")
        plt.close()
    
    def plot_top_pages(self, limit=10):
        """Top N pages les plus visitées"""
        query = f"""
            SELECT page, COUNT(*) as hits
            FROM web_logs
            WHERE date = CURRENT_DATE() - INTERVAL 1 DAY
            GROUP BY page
            ORDER BY hits DESC
            LIMIT {limit}
        """
        
        df = self.fetch_data(query)
        
        plt.figure(figsize=(12, 8))
        plt.barh(df['page'], df['hits'], color='coral')
        plt.xlabel('Nombre de visites', fontsize=12)
        plt.ylabel('Page', fontsize=12)
        plt.title(f'Top {limit} Pages - Dernières 24h', fontsize=14, fontweight='bold')
        plt.gca().invert_yaxis()
        plt.tight_layout()
        plt.savefig('top_pages.png', dpi=300)
        print("📊 Graphique sauvegardé : top_pages.png")
        plt.close()
    
    def plot_status_codes(self):
        """Distribution des codes HTTP"""
        query = """
            SELECT status_code, COUNT(*) as count
            FROM web_logs
            WHERE date = CURRENT_DATE() - INTERVAL 1 DAY
            GROUP BY status_code
            ORDER BY status_code
        """
        
        df = self.fetch_data(query)
        
        colors = {200: 'green', 404: 'orange', 500: 'red', 301: 'blue'}
        df['color'] = df['status_code'].map(colors).fillna('gray')
        
        plt.figure(figsize=(10, 6))
        plt.bar(df['status_code'].astype(str), df['count'], color=df['color'], alpha=0.7)
        plt.xlabel('Code HTTP', fontsize=12)
        plt.ylabel('Nombre de requêtes', fontsize=12)
        plt.title('Distribution des codes de statut HTTP', fontsize=14, fontweight='bold')
        plt.xticks(rotation=45)
        plt.tight_layout()
        plt.savefig('status_codes.png', dpi=300)
        print("📊 Graphique sauvegardé : status_codes.png")
        plt.close()
    
    def plot_response_times(self):
        """Analyse des temps de réponse par page"""
        query = """
            SELECT page, 
                   AVG(response_time) as avg_time,
                   MAX(response_time) as max_time,
                   MIN(response_time) as min_time
            FROM web_logs
            WHERE date = CURRENT_DATE() - INTERVAL 1 DAY
            GROUP BY page
            HAVING COUNT(*) > 10
            ORDER BY avg_time DESC
            LIMIT 10
        """
        
        df = self.fetch_data(query)
        
        fig, ax = plt.subplots(figsize=(12, 8))
        x = range(len(df))
        
        ax.barh(x, df['avg_time'], xerr=[
            df['avg_time'] - df['min_time'],
            df['max_time'] - df['avg_time']
        ], color='skyblue', alpha=0.7, capsize=5)
        
        ax.set_yticks(x)
        ax.set_yticklabels(df['page'])
        ax.set_xlabel('Temps de réponse (ms)', fontsize=12)
        ax.set_ylabel('Page', fontsize=12)
        ax.set_title('Temps de réponse moyen par page', fontsize=14, fontweight='bold')
        ax.invert_yaxis()
        plt.tight_layout()
        plt.savefig('response_times.png', dpi=300)
        print("📊 Graphique sauvegardé : response_times.png")
        plt.close()
    
    def plot_weekly_trend(self):
        """Tendance hebdomadaire"""
        query = """
            SELECT date, 
                   COUNT(*) as requests,
                   COUNT(DISTINCT ip) as unique_visitors
            FROM web_logs
            WHERE date >= CURRENT_DATE() - INTERVAL 7 DAYS
            GROUP BY date
            ORDER BY date
        """
        
        df = self.fetch_data(query)
        df['date'] = pd.to_datetime(df['date'])
        
        fig, ax1 = plt.subplots(figsize=(14, 6))
        
        ax1.plot(df['date'], df['requests'], marker='o', 
                linewidth=2, label='Requêtes totales', color='steelblue')
        ax1.set_xlabel('Date', fontsize=12)
        ax1.set_ylabel('Nombre de requêtes', fontsize=12, color='steelblue')
        ax1.tick_params(axis='y', labelcolor='steelblue')
        
        ax2 = ax1.twinx()
        ax2.plot(df['date'], df['unique_visitors'], marker='s', 
                linewidth=2, label='Visiteurs uniques', color='coral')
        ax2.set_ylabel('Visiteurs uniques', fontsize=12, color='coral')
        ax2.tick_params(axis='y', labelcolor='coral')
        
        plt.title('Tendance hebdomadaire du trafic', fontsize=14, fontweight='bold')
        fig.tight_layout()
        plt.savefig('weekly_trend.png', dpi=300)
        print("📊 Graphique sauvegardé : weekly_trend.png")
        plt.close()
    
    def plot_error_analysis(self):
        """Analyse des erreurs"""
        query = """
            SELECT page, status_code, COUNT(*) as error_count
            FROM web_logs
            WHERE status_code >= 400
              AND date >= CURRENT_DATE() - INTERVAL 7 DAYS
            GROUP BY page, status_code
            ORDER BY error_count DESC
            LIMIT 15
        """
        
        df = self.fetch_data(query)
        df['label'] = df['page'] + ' [' + df['status_code'].astype(str) + ']'
        
        plt.figure(figsize=(12, 8))
        plt.barh(df['label'], df['error_count'], color='crimson', alpha=0.7)
        plt.xlabel('Nombre d\'erreurs', fontsize=12)
        plt.ylabel('Page [Code HTTP]', fontsize=12)
        plt.title('Top 15 erreurs (7 derniers jours)', fontsize=14, fontweight='bold')
        plt.gca().invert_yaxis()
        plt.tight_layout()
        plt.savefig('error_analysis.png', dpi=300)
        print("📊 Graphique sauvegardé : error_analysis.png")
        plt.close()
    
    def generate_dashboard(self):
        """Génère tous les graphiques"""
        print("\n🎨 Génération du dashboard complet...")
        print("=" * 50)
        
        try:
            self.plot_hourly_traffic()
            self.plot_top_pages()
            self.plot_status_codes()
            self.plot_response_times()
            self.plot_weekly_trend()
            self.plot_error_analysis()
            
            print("=" * 50)
            print("✅ Dashboard complet généré avec succès!")
            print("📁 Fichiers créés dans le répertoire courant")
            
        except Exception as e:
            print(f"❌ Erreur lors de la génération : {e}")
    
    def close(self):
        """Ferme la connexion"""
        self.conn.close()
        print("🔌 Connexion fermée")

def main():
    """Fonction principale"""
    print("🚀 Démarrage de la visualisation des logs web")
    print("=" * 50)
    
    # Créer le visualiseur
    viz = WebLogsVisualizer(host='localhost', port=10000)
    
    # Générer le dashboard
    viz.generate_dashboard()
    
    # Fermer la connexion
    viz.close()

if __name__ == "__main__":
    main()
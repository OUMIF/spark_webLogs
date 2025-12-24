import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime
import subprocess
import json
import warnings
warnings.filterwarnings('ignore')

# Configuration
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("husl")

class WebLogsVisualizer:
    """Classe pour visualiser les données des logs web via Spark"""
    
    def __init__(self):
        """Initialise le visualiseur"""
        print("✅ Visualiseur initialisé (mode Spark/HDFS)")
    
    def run_spark_query(self, query_script):
        """Exécute une requête Spark et retourne les résultats en JSON"""
        # Créer un script Spark temporaire
        script = f"""
from pyspark.sql import SparkSession
import json

spark = SparkSession.builder.appName("Query").getOrCreate()
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")

{query_script}

spark.stop()
"""
        
        # Écrire le script dans le conteneur
        with open('temp_query.py', 'w') as f:
            f.write(script)
        
        # Copier et exécuter
        subprocess.run(['docker', 'cp', 'temp_query.py', 'spark-master:/tmp/'], 
                      capture_output=True)
        result = subprocess.run(
            ['docker', 'exec', 'spark-master', '/spark/bin/spark-submit', '/tmp/temp_query.py'],
            capture_output=True, text=True
        )
        
        # Parser le résultat
        try:
            # Chercher les lignes JSON dans la sortie
            lines = result.stdout.split('\n')
            for line in lines:
                if line.startswith('[{') or line.startswith('{'):
                    return json.loads(line)
        except:
            pass
        return []
    
    def get_hourly_traffic(self):
        """Récupère le trafic horaire"""
        query = """
result = df.groupBy("hour").count().orderBy("hour").toPandas()
print(result.to_json(orient='records'))
"""
        return self.run_spark_query(query)
    
    def get_top_pages(self, limit=10):
        """Top N pages les plus visitées"""
        query = f"""
result = df.groupBy("page").count().orderBy("count", ascending=False).limit({limit}).toPandas()
print(result.to_json(orient='records'))
"""
        return self.run_spark_query(query)
    
    def plot_hourly_traffic_simple(self):
        """Graphique du trafic par heure - version simplifiée"""
        print("📊 Génération du graphique : Trafic horaire...")
        
        # Utiliser docker exec pour obtenir les données
        cmd = """
docker exec spark-master /spark/bin/spark-submit --master local[1] /dev/stdin << 'EOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("HourlyTraffic").getOrCreate()
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")
result = df.groupBy("hour").count().orderBy("hour").toPandas()
for _, row in result.iterrows():
    print(f"{row['hour']},{row['count']}")
spark.stop()
EOF
"""
        
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        
        # Parser les résultats
        data = {'hour': [], 'count': []}
        for line in result.stdout.split('\n'):
            if ',' in line and line[0].isdigit():
                hour, count = line.strip().split(',')
                data['hour'].append(int(hour))
                data['count'].append(int(count))
        
        if not data['hour']:
            print("⚠️  Aucune donnée disponible")
            return
        
        # Créer le graphique
        plt.figure(figsize=(12, 6))
        plt.bar(data['hour'], data['count'], color='steelblue', alpha=0.7)
        plt.xlabel('Heure de la journée', fontsize=12)
        plt.ylabel('Nombre de requêtes', fontsize=12)
        plt.title('Trafic horaire', fontsize=14, fontweight='bold')
        plt.xticks(range(24))
        plt.grid(axis='y', alpha=0.3)
        plt.tight_layout()
        plt.savefig('hourly_traffic.png', dpi=300)
        print("✅ Graphique sauvegardé : hourly_traffic.png")
        plt.close()
    
    def plot_top_pages_simple(self, limit=10):
        """Top N pages - version simplifiée"""
        print(f"📊 Génération du graphique : Top {limit} pages...")
        
        cmd = f"""
docker exec spark-master /spark/bin/spark-submit --master local[1] /dev/stdin << 'EOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("TopPages").getOrCreate()
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")
result = df.groupBy("page").count().orderBy("count", ascending=False).limit({limit}).toPandas()
for _, row in result.iterrows():
    print(f"{{row['page']}},{{row['count']}}")
spark.stop()
EOF
"""
        
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        
        # Parser les résultats
        data = {'page': [], 'count': []}
        for line in result.stdout.split('\n'):
            if ',' in line and '/' in line:
                parts = line.strip().rsplit(',', 1)
                if len(parts) == 2:
                    page, count = parts
                    data['page'].append(page)
                    data['count'].append(int(count))
        
        if not data['page']:
            print("⚠️  Aucune donnée disponible")
            return
        
        # Créer le graphique
        plt.figure(figsize=(12, 8))
        plt.barh(data['page'], data['count'], color='coral')
        plt.xlabel('Nombre de visites', fontsize=12)
        plt.ylabel('Page', fontsize=12)
        plt.title(f'Top {limit} Pages', fontsize=14, fontweight='bold')
        plt.gca().invert_yaxis()
        plt.tight_layout()
        plt.savefig('top_pages.png', dpi=300)
        print("✅ Graphique sauvegardé : top_pages.png")
        plt.close()
    
    def plot_status_codes_simple(self):
        """Distribution des codes HTTP - version simplifiée"""
        print("📊 Génération du graphique : Codes HTTP...")
        
        cmd = """
docker exec spark-master /spark/bin/spark-submit --master local[1] /dev/stdin << 'EOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("StatusCodes").getOrCreate()
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")
result = df.groupBy("status_code").count().orderBy("status_code").toPandas()
for _, row in result.iterrows():
    print(f"{row['status_code']},{row['count']}")
spark.stop()
EOF
"""
        
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        
        # Parser les résultats
        data = {'status_code': [], 'count': []}
        for line in result.stdout.split('\n'):
            if ',' in line and line[0].isdigit():
                code, count = line.strip().split(',')
                data['status_code'].append(int(code))
                data['count'].append(int(count))
        
        if not data['status_code']:
            print("⚠️  Aucune donnée disponible")
            return
        
        # Couleurs par code
        colors = []
        for code in data['status_code']:
            if code == 200:
                colors.append('green')
            elif code == 404:
                colors.append('orange')
            elif code == 500:
                colors.append('red')
            elif code == 301:
                colors.append('blue')
            else:
                colors.append('gray')
        
        # Créer le graphique
        plt.figure(figsize=(10, 6))
        plt.bar([str(c) for c in data['status_code']], data['count'], 
               color=colors, alpha=0.7)
        plt.xlabel('Code HTTP', fontsize=12)
        plt.ylabel('Nombre de requêtes', fontsize=12)
        plt.title('Distribution des codes de statut HTTP', fontsize=14, fontweight='bold')
        plt.xticks(rotation=45)
        plt.tight_layout()
        plt.savefig('status_codes.png', dpi=300)
        print("✅ Graphique sauvegardé : status_codes.png")
        plt.close()
    
    def generate_dashboard(self):
        """Génère tous les graphiques"""
        print("\n🎨 Génération du dashboard complet...")
        print("=" * 50)
        
        try:
            self.plot_hourly_traffic_simple()
            self.plot_top_pages_simple()
            self.plot_status_codes_simple()
            
            print("=" * 50)
            print("✅ Dashboard complet généré avec succès!")
            print("📁 Fichiers créés :")
            print("   - hourly_traffic.png")
            print("   - top_pages.png")
            print("   - status_codes.png")
            
        except Exception as e:
            print(f"❌ Erreur lors de la génération : {e}")

def main():
    """Fonction principale"""
    print("🚀 Démarrage de la visualisation des logs web")
    print("=" * 50)
    
    # Créer le visualiseur
    viz = WebLogsVisualizer()
    
    # Générer le dashboard
    viz.generate_dashboard()

if __name__ == "__main__":
    main()
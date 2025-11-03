from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
import matplotlib.pyplot as plt
import pandas as pd

# Initialisation de la session Spark
spark = SparkSession.builder \
    .appName("AnalyseConsommationEau") \
    .getOrCreate()

# 1. Charger le fichier CSV en RDD et supprimer l'en-tête
file_path = "data/cleaned_global_water_consumption.csv"
water_rdd = spark.sparkContext.textFile(file_path)
header = water_rdd.first()
water_rdd = water_rdd.filter(lambda line: line != header)

# 2. Transformer les données pour les rendre exploitables
def parse_line(line):
    parts = line.split(',')
    try:
        country = parts[0]
        year = int(parts[1])
        total_water = float(parts[2]) if parts[2] != '' else 0.0
        agri_water = float(parts[3]) if parts[3] != '' else 0.0
        ind_water = float(parts[4]) if parts[4] != '' else 0.0
        dom_water = float(parts[5]) if parts[5] != '' else 0.0
        precipitation = float(parts[6]) if parts[6] != '' else 0.0
        groundwater = float(parts[7]) if parts[7] != '' else 0.0
        return (country, year, total_water, agri_water, ind_water, dom_water, precipitation, groundwater)
    except:
        return None

# 3. Appliquer les transformations
parsed_rdd = water_rdd.map(parse_line).filter(lambda x: x is not None)

# Filtrer les valeurs aberrantes (consommation négative ou très élevée)
filtered_rdd = parsed_rdd.filter(lambda x: x[2] >= 0 and x[2] < 1e6)

# Calculer la consommation totale d'eau par pays
total_by_country = filtered_rdd.map(lambda x: (x[0], x[2])) \
                             .reduceByKey(lambda a, b: a + b) \
                             .sortByKey()

# Afficher les 10 premiers résultats
print("Consommation totale par pays (tri alphabétique):")
print(total_by_country.take(10))





# 4. Convertir en DataFrame et créer une vue temporaire
schema = StructType([
    StructField("country", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("total_water", DoubleType(), True),
    StructField("agri_water", DoubleType(), True),
    StructField("ind_water", DoubleType(), True),
    StructField("dom_water", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    StructField("groundwater", DoubleType(), True)
])

water_df = spark.createDataFrame(filtered_rdd, schema)
water_df.createOrReplaceTempView("water_consumption")

# 5. Exécuter les requêtes SQL

# a. Pays avec la consommation d'eau la plus stable (faible écart-type)
stability_query = """
SELECT country, STDDEV(total_water) as stability
FROM water_consumption
GROUP BY country
ORDER BY stability
LIMIT 10
"""
stable_countries = spark.sql(stability_query)
print("Pays avec la consommation d'eau la plus stable:")
stable_countries.show()

# b. Tendances dans les régions arides (faibles précipitations)
arid_query = """
SELECT country, year, total_water, precipitation
FROM water_consumption
WHERE precipitation < 300
ORDER BY year, country
"""
arid_trends = spark.sql(arid_query)
print("Tendances dans les régions arides:")
arid_trends.show(10)

# c. Pics de consommation d'eau
peaks_query = """
SELECT country, year, total_water,
       (total_water - LAG(total_water, 1) OVER (PARTITION BY country ORDER BY year)) / 
       LAG(total_water, 1) OVER (PARTITION BY country ORDER BY year) * 100 as increase_percent
FROM water_consumption
ORDER BY increase_percent DESC
LIMIT 10
"""
water_peaks = spark.sql(peaks_query)
print("Pics de consommation d'eau:")
water_peaks.show()

# Liste des pays développés (à adapter selon votre dataset)
developed_countries = ["United States", "Canada", "Germany", "France", "United Kingdom", "Japan", "Australia"]

# d. Comparaison pays développés vs en développement
development_query = f"""
SELECT 
    CASE WHEN country IN {tuple(developed_countries)} THEN 'Developed' ELSE 'Developing' END as development_status,
    AVG(total_water) as avg_consumption,
    AVG(agri_water) as avg_agri,
    AVG(ind_water) as avg_ind,
    AVG(dom_water) as avg_dom
FROM water_consumption
GROUP BY development_status
"""
development_comparison = spark.sql(development_query)
print("Comparaison pays développés vs en développement:")
development_comparison.show()

# e. Impact des politiques de conservation (analyse avant/après une certaine année)
policy_query = """
SELECT country,
       AVG(CASE WHEN year < 2010 THEN total_water ELSE NULL END) as pre_policy,
       AVG(CASE WHEN year >= 2010 THEN total_water ELSE NULL END) as post_policy,
       (AVG(CASE WHEN year >= 2010 THEN total_water ELSE NULL END) - 
       AVG(CASE WHEN year < 2010 THEN total_water ELSE NULL END)) as difference
FROM water_consumption
GROUP BY country
HAVING pre_policy IS NOT NULL AND post_policy IS NOT NULL
ORDER BY difference
"""
policy_impact = spark.sql(policy_query)
print("Impact des politiques de conservation (avant/après 2010):")
policy_impact.show(10)



# 6. Convertir les résultats en Pandas DataFrame
stable_countries_pd = stable_countries.toPandas()
development_comparison_pd = development_comparison.toPandas()
water_peaks_pd = water_peaks.toPandas()

# 7. Générer les visualisations

# a. Graphique en barres: consommation par type de pays
plt.figure(figsize=(10, 6))
development_comparison_pd.plot(x='development_status', 
                             y=['avg_agri', 'avg_ind', 'avg_dom'], 
                             kind='bar', 
                             stacked=True)
plt.title('Consommation moyenne d\'eau par secteur et type de pays')
plt.ylabel('Consommation (millions m3)')
plt.xlabel('Type de pays')
plt.xticks(rotation=0)
plt.legend(['Agriculture', 'Industrie', 'Domestique'])
plt.tight_layout()
plt.show()

# b. Graphique en nuage de points: stabilité de la consommation
plt.figure(figsize=(10, 6))
plt.scatter(stable_countries_pd['country'], stable_countries_pd['stability'])
plt.title('Stabilité de la consommation d\'eau par pays')
plt.ylabel('Écart-type de la consommation')
plt.xlabel('Pays')
plt.xticks(rotation=90)
plt.tight_layout()
plt.show()

# c. Visualisation temporelle des pics de consommation
# Préparation des données pour la visualisation temporelle
trend_query = """
SELECT year, region, AVG(total_water) as avg_consumption
FROM (
    SELECT *, 
           CASE 
               WHEN country IN ('United States', 'Canada', 'Mexico') THEN 'North America'
               WHEN country IN ('China', 'India', 'Japan') THEN 'Asia'
               WHEN country IN ('Germany', 'France', 'United Kingdom') THEN 'Europe'
               ELSE 'Other' 
           END as region
    FROM water_consumption
)
GROUP BY year, region
ORDER BY year, region
"""
regional_trends = spark.sql(trend_query).toPandas()

plt.figure(figsize=(12, 6))
for region in regional_trends['region'].unique():
    region_data = regional_trends[regional_trends['region'] == region]
    plt.plot(region_data['year'], region_data['avg_consumption'], label=region)

plt.title('Tendances de consommation d\'eau par région')
plt.ylabel('Consommation moyenne (millions m3)')
plt.xlabel('Année')
plt.legend()
plt.grid(True)
plt.tight_layout()
plt.show()

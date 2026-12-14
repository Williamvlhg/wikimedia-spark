import sys

from pyspark import SparkContext

jour = sys.argv[1]
chemin = f"/work/data/pageviews/{jour}/"

sc = SparkContext(appName=f"pages_fr_{jour}")
sc.setLogLevel("WARN")


def lire_ligne(ligne):
    """Transforme 'fr.m Tour_Eiffel 231 0' en ('Tour_Eiffel', 231).
    Renvoie None si la ligne doit être ignorée."""
    champs = ligne.split(" ")
    if len(champs) != 4:
        return None
    projet, page, vues, _ = champs
    if projet not in ("fr", "fr.m"):
        return None
    if page == "-" or ":" in page:
        return None
    return (page, int(vues))


lignes = sc.textFile(chemin)
vues = lignes.map(lire_ligne).filter(lambda x: x is not None)

vues_par_page = vues.reduceByKey(lambda a, b: a + b).cache()

q1 = vues_par_page.count()
q2 = vues_par_page.values().sum()
q3 = vues_par_page.takeOrdered(10, key=lambda x: -x[1])
q4 = (
    vues_par_page
    .map(lambda x: (len(x[0].split("_")), x[1]))
    .reduceByKey(lambda a, b: a + b)
    .sortByKey()
    .collect()
)
  
print(f" Wikipédia, jour {jour} ")

print(f"Q1 - Pages distinctes : {q1}")

print(f"Q2 - Vues totales : {q2}")

print("Q3 - Top 10 des articles :")
for rang, (page, total) in enumerate(q3, start=1):
    print(f"  {rang:2d}. {page} : {total}")

print("Q4 - Vues par nombre de mots du titre :")
for nb_mots, total in q4:
    print(f"  {nb_mots} mot(s) : {total}")

sc.stop()
import pandas as pd

print("====================RESULTS==================")
# Explore results.csv
df_results = pd.read_csv("./data/raw/results.csv")

print("-------5 premieres lignes-----------")
print(df_results.head())

print("-------Nb de matchs au total-----------")
print(len(df_results.index))

print("-------Nb de matchs du Maroc à domicile-----------")
print(
    len(df_results[df_results["home_team"] == "Morocco"].index)
)
print("-------Nb de matchs du Maroc à l'extérieur-----------")
print(
    len(df_results[df_results["away_team"] == "Morocco"].index)
)
print("-------Nb de matchs du Maroc au total-----------")

total_matchs = df_results[(df_results["home_team"] == "Morocco") | (df_results["away_team"] == "Morocco")]
print(len(total_matchs.index))

print("-------Date du premier match du Maroc-----------")
print(total_matchs["date"].min())

print("-------Types des colonnes-----------")
print(df_results.dtypes)


print("-------Valeurs manquantes-----------")
print(df_results.isna().sum())

print("-------Duplicates-----------")
print(df_results[df_results.duplicated() == True])

print("====================GOALSCORERS==================")
# Explore goalscorers.csv
df_scorers = pd.read_csv("./data/raw/goalscorers.csv")

print("-------5 premieres lignes-----------")
print(df_scorers.head())

print("-------Nb de goalscores au total-----------")
print(len(df_scorers.index))

print("-------Nb de buteurs du Maroc-----------")
print(
    len(df_scorers[df_scorers["team"] == "Morocco"].index)
)
print("-------Nb de buteurs distincts du Maroc à domicile-----------")
print(
    len(pd.unique(df_scorers[df_scorers["team"] == "Morocco"]["scorer"]))
)
print("-------Types des colonnes-----------")
print(df_scorers.dtypes)


print("-------Valeurs manquantes-----------")
print(df_scorers.isna().sum())

print("-------Duplicates-----------")
print(df_scorers[df_scorers.duplicated() == True])

print("====================SHOOTOUTS==================")
# Explore shootouts.csv
df_shootouts = pd.read_csv("./data/raw/shootouts.csv")

print("-------5 premieres lignes-----------")
print(df_shootouts.head())

print("-------Nb de seances de penos au total-----------")
print(len(df_shootouts.index))

print("-------Types des colonnes-----------")
print(df_shootouts.dtypes)

print("-------Maroc à domicile-----------")
print(
    len(df_shootouts[df_shootouts["home_team"] == "Morocco"].index)
)
print(
    df_shootouts[df_shootouts["home_team"] == "Morocco"].head()
)
print("-------Maroc à l'extérieur-----------")
print(
    len(df_shootouts[df_shootouts["away_team"] == "Morocco"].index)
)
print(
    df_shootouts[df_shootouts["away_team"] == "Morocco"].head()
)

print("-------Valeurs manquantes-----------")
print(df_shootouts.isna().sum())

print("-------Duplicates-----------")
print(df_shootouts[df_shootouts.duplicated() == True])

print("====================former names==================")
# Explore shootouts.csv
df_shootouts = pd.read_csv("./data/raw/former_names.csv")


print("-------Nb d'éléments total-----------")
print(len(df_shootouts.index))



print("-------Valeurs manquantes-----------")
print(df_shootouts.isna().sum())

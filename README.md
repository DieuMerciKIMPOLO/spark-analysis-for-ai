# spark-analysis-for-ai
Analyse des logs Spark par Mistral Workflows : Jupyter génère les jobs, le Spark History Server conserve les logs, un workflow Mistral les lit via l'API du History Server, les classe (liste verte si propre, cause + piste de solution + lien vers le log si erreur) et publie des rapports journaliers versionnés.

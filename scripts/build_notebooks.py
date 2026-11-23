"""
build_notebooks.py - Génère les notebooks à partir des scripts (format « percent »).

Une seule source de vérité : les scripts .py (exécutables tels quels) contiennent des
cellules délimitées par « # %% » (code) et « # %% [markdown] » (texte). Ce script les
convertit en notebooks .ipynb, sans dépendance externe (pas besoin de jupytext).

    python scripts/build_notebooks.py
"""
import json
import os

ICI = os.path.dirname(os.path.abspath(__file__))
NB_DIR = os.path.join(os.path.dirname(ICI), "notebooks")

CORRESPONDANCE = {
    "partie1_cluster.py": "01_partie1_cluster.ipynb",
    "partie2_rdd.py": "02_partie2_rdd.ipynb",
    "partie3_dataframe.py": "03_partie3_sql.ipynb",
}


def cellules(texte):
    blocs, courant, type_courant = [], [], None
    for ligne in texte.splitlines():
        if ligne.startswith("# %%"):
            if type_courant is not None:
                blocs.append((type_courant, courant))
            type_courant = "markdown" if "[markdown]" in ligne else "code"
            courant = []
        elif type_courant is not None:
            if type_courant == "markdown":
                ligne = ligne[2:] if ligne.startswith("# ") else ligne.lstrip("#")
            courant.append(ligne)
    if type_courant is not None:
        blocs.append((type_courant, courant))

    resultat = []
    for type_c, lignes in blocs:
        while lignes and not lignes[-1].strip():
            lignes.pop()
        while lignes and not lignes[0].strip():
            lignes.pop(0)
        source = [l + "\n" for l in lignes]
        if source:
            source[-1] = source[-1].rstrip("\n")
        cell = {"cell_type": type_c, "metadata": {}, "source": source}
        if type_c == "code":
            cell.update({"execution_count": None, "outputs": []})
        resultat.append(cell)
    return resultat


def main():
    os.makedirs(NB_DIR, exist_ok=True)
    for script, nb in CORRESPONDANCE.items():
        with open(os.path.join(ICI, script), encoding="utf-8") as f:
            cells = cellules(f.read())
        notebook = {
            "cells": cells,
            "metadata": {
                "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                "language_info": {"name": "python", "version": "3.8"},
            },
            "nbformat": 4,
            "nbformat_minor": 5,
        }
        for i, c in enumerate(cells):
            c["id"] = "{}-{:02d}".format(nb[:2], i)
        with open(os.path.join(NB_DIR, nb), "w", encoding="utf-8") as f:
            json.dump(notebook, f, ensure_ascii=False, indent=1)
        print("{} -> notebooks/{} ({} cellules)".format(script, nb, len(cells)))


if __name__ == "__main__":
    main()

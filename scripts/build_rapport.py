"""
build_rapport.py - Convertit rapport/rapport_jalon1.md en HTML imprimable (A4).

À exécuter dans le conteneur Jupyter (mistune y est installé avec nbconvert) :
    docker exec -w /home/jovyan/work pedali-jupyter python scripts/build_rapport.py
Puis, sous Windows, imprimer le HTML en PDF avec Edge (commande dans le README).
"""
import os
import re

import mistune

ICI = os.path.dirname(os.path.abspath(__file__))
RAPPORT = os.path.join(os.path.dirname(ICI), "rapport")
SOURCE = os.path.join(RAPPORT, "rapport_jalon1.md")
SORTIE = os.path.join(RAPPORT, "rapport_jalon1.html")

CSS = """
@page { size: A4; margin: 16mm 15mm 16mm 15mm; }
body { font-family: "Segoe UI", Calibri, Arial, sans-serif; font-size: 10pt; line-height: 1.4;
       color: #1a1a1a; }
h1 { font-size: 17pt; color: #0b3d6b; border-bottom: 2px solid #0b3d6b; padding-bottom: 4px; margin-top: 0; }
h2 { font-size: 13.5pt; color: #0b3d6b; margin-top: 18px; border-bottom: 1px solid #c9d6e3; padding-bottom: 2px;
     page-break-after: avoid; }
p, li { text-align: justify; }
blockquote { margin: 6px 0; padding: 4px 10px; border-left: 3px solid #9bb6d0; color: #444; background: #f4f7fa; }
code { font-family: Consolas, "Courier New", monospace; font-size: 8.8pt; background: #f1f3f5;
       padding: 0 2px; border-radius: 2px; }
pre { background: #f6f8fa; border: 1px solid #dde3ea; padding: 6px 8px; font-size: 8.3pt;
      white-space: pre-wrap; page-break-inside: avoid; }
pre code { background: none; padding: 0; }
table { border-collapse: collapse; width: 100%; margin: 6px 0 10px; font-size: 9pt; page-break-inside: avoid; }
th, td { border: 1px solid #c9d1da; padding: 3px 6px; vertical-align: top; }
th { background: #e8eef5; }
td:not(:first-child) { text-align: left; }
hr { border: none; border-top: 1px solid #ccc; margin: 14px 0; }
figure { margin: 8px 0 12px; text-align: center; page-break-inside: avoid; }
figure img { max-width: 100%; max-height: 105mm; border: 1px solid #ccd; }
figcaption { font-size: 8.5pt; color: #555; font-style: italic; margin-top: 3px; }
"""


def main():
    # Usage : build_rapport.py [source.md]  (défaut : rapport/rapport_jalon1.md)
    import sys
    global SOURCE, SORTIE
    if len(sys.argv) > 1:
        SOURCE = os.path.abspath(sys.argv[1])
        SORTIE = os.path.splitext(SOURCE)[0] + ".html"
    with open(SOURCE, encoding="utf-8") as f:
        md = f.read()
    convertir = mistune.create_markdown(escape=False, plugins=["table", "strikethrough"])
    html = convertir(md)
    # image seule dans un paragraphe -> figure avec légende (texte alternatif)
    html = re.sub(r'<p><img src="([^"]+)" alt="([^"]*)"\s*/?></p>',
                  r'<figure><img src="\1" alt="\2"><figcaption>\2</figcaption></figure>', html)
    page = ("<!doctype html><html lang='fr'><head><meta charset='utf-8'>"
            "<title>Pedali.ma - Rapport jalon 1</title><style>{}</style></head>"
            "<body>{}</body></html>").format(CSS, html)
    with open(SORTIE, "w", encoding="utf-8") as f:
        f.write(page)
    print("HTML écrit :", SORTIE)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Monitor semanal das alíquotas de ICMS.

Não existe base oficial única com o ICMS das 27 UFs. Este script lê tabelas
públicas de sites independentes e compara a alíquota GERAL (modal) de cada UF
com icms_modal_referencia.csv. Avisa quando:

  1. pelo menos 2 fontes concordam numa alíquota diferente da registrada;
  2. uma pendência de icms_pendencias.csv entra em vigor em até 45 dias
     (ou já entrou) e continua com STATUS = confirmar;
  3. menos de 2 fontes puderam ser lidas (monitor sem visão).

NUNCA altera aliquotas_icms.csv sozinho. A alíquota de medicamentos pode ser
diferente da geral (ex.: DF 17% × 20%) e um erro aqui muda o preço de um
estado inteiro. A correção é feita por pessoa, com a lei em mãos.

Saída: logs/alertas_icms.md (vazio = tudo certo).
"""
import argparse
import csv
import re
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

from bs4 import BeautifulSoup

RAIZ = Path(__file__).resolve().parent
FONTES = [
    "https://www.ncmbrasil.com.br/icms",
    "https://brasilindicadores.com.br/icms/",
    "https://www.barbieriadvogados.com/tabela-icms-2026/",
    "https://scholante.com/tabela-icms-2026-2027-aliquotas-por-estado/",
    "https://www.paggo.com.br/blog/tabela-icms",
]
ESTADOS = {
    "AC": "Acre", "AL": "Alagoas", "AM": "Amazonas", "AP": "Amapá", "BA": "Bahia",
    "CE": "Ceará", "DF": "Distrito Federal", "ES": "Espírito Santo", "GO": "Goiás",
    "MA": "Maranhão", "MG": "Minas Gerais", "MS": "Mato Grosso do Sul",
    "MT": "Mato Grosso", "PA": "Pará", "PB": "Paraíba", "PE": "Pernambuco",
    "PI": "Piauí", "PR": "Paraná", "RJ": "Rio de Janeiro", "RN": "Rio Grande do Norte",
    "RO": "Rondônia", "RR": "Roraima", "RS": "Rio Grande do Sul", "SC": "Santa Catarina",
    "SE": "Sergipe", "SP": "São Paulo", "TO": "Tocantins",
}
RE_UF = re.compile(r"\b(" + "|".join(ESTADOS) + r")\b")
RE_CELULA_PCT = re.compile(r"^\s*(\d{2}(?:[.,]\d+)?)\s*%")
MIN_UFS = 25          # abaixo disso a fonte é descartada (layout mudou)
DIAS_AVISO = 45


def pct(texto: str) -> float:
    return float(texto.replace("%", "").replace(",", ".").strip())


def fmt(v: float) -> str:
    return f"{v:g}%".replace(".", ",")


def extrair(html: str) -> dict:
    """{UF: alíquota} da primeira tabela com quase todas as UFs, uma linha por UF."""
    for tabela in BeautifulSoup(html, "html.parser").find_all("table"):
        achado = {}
        for tr in tabela.find_all("tr"):
            celulas = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
            if len(celulas) < 2:
                continue
            m = RE_UF.search(celulas[0])
            # A 1ª célula com percentual é a alíquota geral (matrizes
            # interestaduais começam em 7%/12% e caem no filtro de faixa).
            p = next((RE_CELULA_PCT.match(c) for c in celulas[1:] if RE_CELULA_PCT.match(c)), None)
            if m and p and 16 <= pct(p.group(1)) <= 26:
                achado.setdefault(m.group(1), pct(p.group(1)))
        if len(achado) >= MIN_UFS:
            return achado
    return {}


def ler_csv(nome: str) -> list:
    with open(RAIZ / nome, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def modal_registrada(linhas: list, hoje: date) -> tuple:
    """(vigente por UF, valores aceitos por UF — inclui mudanças já registradas)."""
    vigente, aceitos = {}, {}
    for r in sorted(linhas, key=lambda x: x["VIGENCIA_INICIO"]):
        v = pct(r["MODAL"])
        if date.fromisoformat(r["VIGENCIA_INICIO"]) <= hoje:
            vigente[r["UF"]] = v
            aceitos[r["UF"]] = {v}
        else:
            aceitos.setdefault(r["UF"], set()).add(v)
    aceitos.setdefault("RJ", set()).add(22.0)  # 20% + 2% de FECP
    return vigente, aceitos


def avaliar(leituras: dict, modal: list, pendencias: list, hoje: date) -> list:
    alertas = []
    vigente, aceitos = modal_registrada(modal, hoje)
    if len(leituras) < 2:
        alertas.append(f"Só {len(leituras)} fonte(s) de ICMS pôde(puderam) ser lida(s). "
                       "Conferir as alíquotas manualmente e revisar a lista FONTES.")
    for uf in ESTADOS:
        votos = Counter(t[uf] for t in leituras.values() if uf in t)
        for valor, n in votos.items():
            if n >= 2 and valor not in aceitos[uf]:
                fontes = ", ".join(u for u, t in leituras.items() if t.get(uf) == valor)
                alertas.append(f"{uf} ({ESTADOS[uf]}): {n} fontes indicam {fmt(valor)}; "
                               f"registrado {fmt(vigente[uf])}. Fontes: {fontes}")
    for p in pendencias:
        inicio = date.fromisoformat(p["VIGENCIA_INICIO"])
        if p["STATUS"].strip().lower() == "confirmar" and inicio <= hoje + timedelta(DIAS_AVISO):
            alertas.append(f"{p['UF']}: {p['NORMA']} — {p['ALIQUOTA_NOVA']} a partir de "
                           f"{inicio:%d/%m/%Y}. {p['OBS']}")
    return alertas


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--hoje", type=date.fromisoformat, default=date.today())
    hoje = ap.parse_args().hoje
    import etl_cmed

    config = etl_cmed.carregar_config(str(RAIZ / "config.yaml"))
    sessao = etl_cmed.criar_sessao_http(config)
    leituras = {}
    for url in FONTES:
        try:
            resp = sessao.get(url, timeout=40)
            resp.raise_for_status()
            tabela = extrair(resp.text)
            print(f"{url}: {len(tabela)} UFs lidas")
            if tabela:
                leituras[url] = tabela
        except Exception as e:  # uma fonte fora do ar não derruba o monitor
            print(f"{url}: falhou ({type(e).__name__})")

    alertas = avaliar(leituras, ler_csv("icms_modal_referencia.csv"),
                      ler_csv("icms_pendencias.csv"), hoje)
    saida = RAIZ / "logs" / "alertas_icms.md"
    saida.parent.mkdir(exist_ok=True)
    saida.write_text("".join(f"- {a}\n" for a in alertas), encoding="utf-8")
    print("\n".join(alertas) or "Nenhuma mudança de ICMS detectada.")


if __name__ == "__main__":
    main()

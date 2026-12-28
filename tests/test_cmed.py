"""Testes sem internet: python -m pytest tests -q"""
import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

RAIZ = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(RAIZ), str(RAIZ / "validacao")]
import etl_cmed as etl  # noqa: E402
import gerar_historico_aliquotas as hist  # noqa: E402
import monitorar_icms as icms  # noqa: E402
import validar_contra_cmed as val  # noqa: E402

BASE = "https://www.gov.br/anvisa/pt-br/assuntos/medicamentos/cmed/precos"
ALIQ = [c.replace("PF ", "") for c in etl.COLUNAS_PF]
PIS = "LISTA DE CONCESSÃO DE CRÉDITO TRIBUTÁRIO (PIS/COFINS)"


def lista(tipo, n=12, fator=1.0, extra=None, sem=None):
    linhas = []
    for i in range(n):
        ean = f"78900000{i:04d}"
        dv = (10 - sum(int(c) * (1 if k % 2 == 0 else 3) for k, c in enumerate(ean)) % 10) % 10
        r = {"SUBSTÂNCIA": "S", "CNPJ": "1", "LABORATÓRIO": "L", "CÓDIGO GGREM": f"5{i:014d}",
             "REGISTRO": "1", "EAN 1": f"{ean}{dv}", "EAN 2": "    -     ", "EAN 3": "    -     ",
             "PRODUTO": f"P{i}", "APRESENTAÇÃO": "A", "CLASSE TERAPÊUTICA": "C",
             "TIPO DE PRODUTO (STATUS DO PRODUTO)": "Genérico", "REGIME DE PREÇO": "Regulado"}
        for k, a in enumerate(ALIQ):
            r[f"{tipo} {a}"] = f"{(100 + i + k) * fator * (1.38 if tipo == 'PMC' else 1):.2f}".replace(".", ",") \
                + ("*" if i == 0 else "")
        r[f"{tipo} 17% ALC"] = "1,00"
        r.update({"RESTRIÇÃO HOSPITALAR": "Não", "CAP": "Não", "CONFAZ 87": "Não", "ICMS 0%": "Não",
                  PIS: ["Positiva", "Negativa", "Neutra"][i % 3], "TARJA": "Vermelha", **(extra or {})})
        linhas.append(r)
    df = pd.DataFrame(linhas)
    return df.drop(columns=sem) if sem else df


class Resposta:
    status_code, headers = 200, {}

    def __init__(self, url, corpo):
        self.url, self.content = url, corpo
        self.text = corpo.decode("utf-8", "ignore")

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self.content


class Site:
    """Imita o site da ANVISA: página atual, edições anteriores e planilhas."""

    def __init__(self, tmp):
        self.tmp, self.arq, self.baixados = tmp, {}, 0

    def publicar(self, carimbo, pmc, pf):
        for t, df in (("pmc", pmc), ("pmvg", pf)):
            f = self.tmp / f"{t}.xlsx"
            df.to_excel(f, index=False)
            self.arq[f"lista_{t}_{carimbo}.xlsx"] = f.read_bytes()
        self.atual = carimbo

    def get(self, url, **_):
        if ".xlsx" in url:
            self.baixados += 1
            nome = url.split("/arquivos/")[1].split("/")[0]
            return Resposta(url, self.arq[nome])
        nomes = self.arq if "anos-anteriores" in url else [n for n in self.arq if self.atual in n]
        return Resposta(url, "".join(
            f'<a href="/anvisa/pt-br/assuntos/medicamentos/cmed/precos/arquivos/{n}/@@download/file">'
            f'{"PMVG" if "pmvg" in n else "PMC"} - xls</a>' for n in nomes).encode())


@pytest.fixture
def site(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    s = Site(tmp_path)
    monkeypatch.setattr(etl, "criar_sessao_http", lambda c: s)
    monkeypatch.setattr(etl.time, "sleep", lambda *_: None)
    monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / "saida"))
    etl.ALERTAS.clear()
    return s


def rodar(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["etl_cmed.py", *args])
    etl.main()


def fato(comp):
    return pd.read_parquet(f"dados/processed/fato/fato_precos_{comp}.parquet")


def estado():
    return json.loads(Path(".github/cmed/estado.json").read_text(encoding="utf-8"))


def validar(monkeypatch, comp):
    monkeypatch.setattr(val, "RAIZ", Path.cwd())
    monkeypatch.setattr(val, "SAIDA", Path.cwd() / "validacao")
    monkeypatch.setattr(sys, "argv", ["v", "--competencia", comp, "--pasta-raw", f"dados/raw/{comp}"])
    return val.main()


def test_lista_nova_processa_e_repetida_nao_baixa(site, monkeypatch):
    site.publicar("20261209_1", lista("PMC"), lista("PF"))
    rodar(monkeypatch)
    assert len(fato("2026-12")) == 2 * 12 * 14 and estado()["listas"]["PMC"] == "20261209_1"
    assert validar(monkeypatch, "2026-12") == 0
    assert len(pd.read_parquet("dados/processed/pis_cofins/pis_cofins_2026-12.parquet")) == 12
    n = site.baixados
    rodar(monkeypatch)
    assert site.baixados == n
    site.publicar("20261224_2", lista("PMC", 13), lista("PF", 13))
    rodar(monkeypatch)
    assert site.baixados == n + 2 and len(fato("2026-12")) == 2 * 13 * 14
    assert validar(monkeypatch, "2026-12") == 0


def test_validacao_pega_preco_errado(site, monkeypatch):
    site.publicar("20261209_1", lista("PMC"), lista("PF"))
    rodar(monkeypatch)
    d = fato("2026-12")
    d.loc[5, "VALOR"] += 0.01
    d.to_parquet("dados/processed/fato/fato_precos_2026-12.parquet", index=False)
    assert validar(monkeypatch, "2026-12") == 1


def test_coluna_ausente_interrompe_sem_gravar(site, monkeypatch):
    site.publicar("20270109_1", lista("PMC", sem=["PMC 18%"]), lista("PF"))
    with pytest.raises(SystemExit):
        rodar(monkeypatch)
    assert not Path("dados/processed/fato").exists()


def test_coluna_nova_de_2027_gera_alerta(site, monkeypatch):
    site.publicar("20270109_1", lista("PMC"), lista("PF", extra={"PF CBS/IBS 60%": "1,00"}))
    rodar(monkeypatch)
    assert "PF CBS/IBS 60%" in Path("logs/alertas.md").read_text(encoding="utf-8")


def test_layout_atual_nao_gera_alerta(site, monkeypatch):
    site.publicar("20261209_1", lista("PMC"), lista("PF"))
    rodar(monkeypatch)
    assert Path("logs/alertas.md").read_text(encoding="utf-8") == ""


def test_reprocessar_mes_antigo_nao_regride(site, monkeypatch):
    site.publicar("20260923_1", lista("PMC").assign(PRODUTO="VELHO"), lista("PF").assign(PRODUTO="VELHO"))
    site.publicar("20261209_1", lista("PMC").assign(PRODUTO="NOVO"), lista("PF").assign(PRODUTO="NOVO"))
    rodar(monkeypatch)
    antes = estado()
    rodar(monkeypatch, "--competencia", "2026-09")
    assert estado() == antes and set(fato("2026-09").COMPETENCIA) == {"2026-09"}
    assert fato("2026-09").query("TIPO_PRECO=='PF'").FLAG_ASTERISCO.sum() == 14
    dim = pd.read_csv("dados/processed/dim_medicamento.csv", encoding="utf-8-sig")
    assert set(dim.PRODUTO) == {"NOVO"} and len(dim) == 12


def test_linhas_repetidas_e_queda_e_salto(site, monkeypatch):
    pf = lista("PF")
    site.publicar("20261109_1", lista("PMC"), pd.concat([pf, pf.iloc[[3]]]))
    rodar(monkeypatch)
    assert len(fato("2026-11")) == 2 * 12 * 14
    assert validar(monkeypatch, "2026-11") == 0
    site.publicar("20261209_1", lista("PMC"), lista("PF", fator=10))
    rodar(monkeypatch)
    assert "Conferir na lista oficial" in Path("logs/alertas.md").read_text(encoding="utf-8")
    site.publicar("20270109_1", lista("PMC", 5), lista("PF", 5))
    with pytest.raises(SystemExit):
        rodar(monkeypatch)
    assert not Path("dados/processed/fato/fato_precos_2027-01.parquet").exists()


def test_aliquota_futura_nao_encerra_a_atual():
    df = pd.DataFrame({"UF": ["MS", "MS"], "ALIQUOTA_ICMS": ["17%", "19%"], "ALIQUOTA_ICMS_PCT": [.17, .19],
                       "VIGENCIA_INICIO": [date(2023, 1, 1), date(9000, 1, 1)], "FONTE": "", "OBS": ""})
    assert hist.montar_historico(df).VIGENTE.tolist() == [1, 0]


def tabela(vals, modelo):
    return "<table>" + "".join(modelo(u, icms.fmt(v)) for u, v in vals.items()) + "</table>"


def test_monitor_icms():
    modal, pend = icms.ler_csv("icms_modal_referencia.csv"), icms.ler_csv("icms_pendencias.csv")
    hoje = date(2026, 12, 28)
    vig, _ = icms.modal_registrada(modal, hoje)
    assert len(vig) == 27
    modelos = [
        lambda u, p: f"<tr><td>{u}</td><td>{icms.ESTADOS[u]}</td><td>Norte</td><td>{p}</td><td>2%</td></tr>",
        lambda u, p: f"<tr><td>{icms.ESTADOS[u]} ({u})</td><td>{p}</td><td>Lei 1</td></tr>",
        lambda u, p: f"<tr><td>{u} {icms.ESTADOS[u]}</td><td>Norte</td><td>{p}</td><td>até 2%</td></tr>",
    ]
    ler = lambda v: {str(i): icms.extrair(tabela(v, m)) for i, m in enumerate(modelos)}  # noqa: E731
    assert all(x == vig for x in ler(vig).values())
    assert icms.avaliar(ler(vig), modal, pend, hoje) == []
    a = icms.avaliar(ler({**vig, "PA": 20.5}), modal, pend, hoje)
    assert len(a) == 1 and a[0].startswith("PA (Pará)") and "20,5%" in a[0]
    # Uma fonte isolada divergente não gera alerta; MS a 19% já está previsto.
    um = {**ler(vig), "0": {**vig, "PA": 21.0}}
    assert icms.avaliar(um, modal, pend, hoje) == []
    assert icms.avaliar(ler({**vig, "MS": 19.0}), modal, pend, hoje) == []
    assert "Lei MS 6.666" in icms.avaliar(ler(vig), modal, pend, date(2027, 2, 1))[0]
    assert "fonte(s)" in icms.avaliar({}, modal, pend, hoje)[0]
    matriz = tabela(vig, lambda u, p: f"<tr><td>{u}</td><td>7%</td><td>12%</td><td>{p}</td></tr>")
    assert icms.extrair(matriz) == {}

"""
Interface Streamlit para analisar FIAs (IBOV e SMLL) e Fundos de Previdência (CDI).

Para rodar:
    streamlit run app_fundos.py
"""
import re
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import dados_fundos as dados

st.set_page_config(
    page_title='Fundos de Investimento',
    page_icon='📊',
    layout='wide',
    initial_sidebar_state='expanded',
)

# Paleta pensada para fundo escuro (.streamlit/config.toml)
CORES = {
    'Verde': '#2a9d8f',
    'Dynamo': '#e76f51',
    'IP': '#4cc9f0',
    'Squadra': '#e9c46a',
    'Guepardo': '#b07cd8',
    'AZ Quest Small MID Caps': '#f472b6',
    'Organon Master FIF Ações': '#a3e635',
    'Itaú Flexprev HIGH Yield II': '#38bdf8',
    'Itaú Person Kinea CP Prev': '#fb7185',
    'IBOV': '#94a3b8',
    'SMLL': '#fbbf24',
    'CDI': '#cbd5e1',
}
COR_POSITIVO = '#2a9d8f'
COR_NEGATIVO = '#e76f51'
COR_ALERTA = '#f4a261'
COR_GRADE = 'rgba(255, 255, 255, 0.08)'
COR_LINHA_REF = 'rgba(255, 255, 255, 0.25)'

CNPJ_PARA_NOME = {cnpj: nome for nome, cnpj in dados.FUNDOS.items()}
# O st.cache_data só percebe mudanças no corpo da função cacheada, não em dados_fundos.py.
# Passar a data de modificação do arquivo como argumento invalida o cache quando ele muda.
VERSAO_DADOS = Path(dados.__file__).stat().st_mtime

ATALHOS_PERIODO = ['6M', '1A', '2A', '3A', '5A', 'YTD', 'Tudo', 'Custom']


# ---------------------------------------------------------------------------------------------------------------------
# Estilo visual (CSS leve para refinar hierarquia, métricas e badges)
# ---------------------------------------------------------------------------------------------------------------------
def injetar_css() -> None:
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 1.4rem;
            padding-bottom: 2.5rem;
        }
        [data-testid="stMetricValue"] {
            font-variant-numeric: tabular-nums;
            font-size: 1.55rem;
        }
        [data-testid="stMetricDelta"] {
            font-variant-numeric: tabular-nums;
        }
        .cabecalho-app {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 0.75rem;
            padding: 0.85rem 1.15rem;
            margin-bottom: 1rem;
            border: 1px solid rgba(255, 255, 255, 0.09);
            border-radius: 0.75rem;
            background: linear-gradient(135deg, rgba(22, 27, 34, 0.95), rgba(14, 17, 23, 0.95));
        }
        .cabecalho-titulo {
            font-size: 1.35rem;
            font-weight: 700;
            letter-spacing: -0.01em;
            margin: 0;
            color: #f0f4f8;
        }
        .cabecalho-subtitulo {
            font-size: 0.85rem;
            color: #94a3b8;
            margin: 0.15rem 0 0 0;
        }
        .cabecalho-badges {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 0.5rem;
        }
        .badge-pill {
            display: inline-flex;
            align-items: center;
            gap: 0.45rem;
            padding: 0.3rem 0.7rem;
            border-radius: 999px;
            font-size: 0.82rem;
            font-weight: 500;
            background: rgba(255, 255, 255, 0.06);
            border: 1px solid rgba(255, 255, 255, 0.10);
            color: #e2e8f0;
        }
        .ponto-cor {
            width: 0.55rem;
            height: 0.55rem;
            border-radius: 50%;
            display: inline-block;
        }
        .mov-lista {
            font-size: 0.84rem;
            color: #cbd5e1;
            line-height: 1.45;
            margin-top: 0.35rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------------------------------------------------
# Dados (cache)
# ---------------------------------------------------------------------------------------------------------------------
@st.cache_data(show_spinner='Lendo as cotas diárias...')
def cotas(versao: float) -> pd.DataFrame:
    df = dados.carregar_cotas(list(dados.FUNDOS.values()))
    df['fundo'] = df['cnpj'].map(CNPJ_PARA_NOME)
    return df


@st.cache_data(show_spinner='Lendo IBOV (^BVSP), SMLL e CDI...')
def benchmarks(versao: float) -> pd.DataFrame:
    inicio_cotas = cotas(versao)['data'].min()
    return dados.carregar_benchmarks(inicio=inicio_cotas)


@st.cache_data(show_spinner='Lendo as carteiras (CDA)...')
def carteiras(versao: float) -> pd.DataFrame:
    df = dados.carregar_carteiras(list(dados.FUNDOS.values()))
    df['fundo'] = df['cnpj'].map(CNPJ_PARA_NOME)
    return df


@st.cache_data(show_spinner=False)
def posicoes_fundo(fundo: str, versao: float) -> pd.DataFrame:
    df = carteiras(versao)
    return dados.posicoes_por_ativo(df[df['fundo'] == fundo])


@st.cache_data(show_spinner='Lendo as cotações das ações...')
def retornos_diarios_acoes(versao: float) -> pd.DataFrame:
    return dados.carregar_retornos_diarios(
        dados.tickers_atribuicao(dados.posicoes_por_ativo(carteiras(versao)))
    )


@st.cache_data(show_spinner='Calculando retornos das debêntures (PU do CDA)...')
def retornos_debentures(versao: float) -> pd.DataFrame:
    return dados.retornos_mensais_debentures(carteiras(versao))


@st.cache_data(show_spinner='Calculando a atribuição...')
def atribuicao(fundo: str, versao: float) -> tuple[pd.DataFrame, pd.DataFrame]:
    pos = posicoes_fundo(fundo, versao)
    if dados.eh_previdencia(fundo):
        return dados.atribuicao_mensal(
            pos, serie_cota(fundo), None, benchmarks(versao)['CDI'],
            modo='debentures', ret_mensal_ativos=retornos_debentures(versao),
        )
    return dados.atribuicao_mensal(
        pos, serie_cota(fundo), retornos_diarios_acoes(versao), benchmarks(versao)['CDI'],
        modo='acoes',
    )


def serie_cota(fundo: str) -> pd.Series:
    df = cotas(VERSAO_DADOS)
    return df[df['fundo'] == fundo].set_index('data')['cota'].dropna()


# ---------------------------------------------------------------------------------------------------------------------
# Formatação e helpers visuais
# ---------------------------------------------------------------------------------------------------------------------
def _numero_invalido(x: float) -> bool:
    return pd.isna(x) or (isinstance(x, (int, float, np.floating)) and not np.isfinite(x))


def fmt_pct(x: float, casas: int = 2, sinal: bool = False) -> str:
    if _numero_invalido(x):
        return '-'
    prefixo = '+' if sinal else ''
    return f'{x:{prefixo}.{casas}%}'


def fmt_delta_pct(a: float, b: float, sufixo: str = '') -> str | None:
    if _numero_invalido(a) or _numero_invalido(b):
        return None
    texto = f'{a - b:+.2%}'
    return f'{texto} {sufixo}'.strip()


def fmt_num(x: float, casas: int = 2) -> str:
    return '-' if _numero_invalido(x) else f'{x:.{casas}f}'


def fmt_mi(x: float) -> str:
    if _numero_invalido(x):
        return '-'
    return f'R$ {x / 1e6:,.1f} mi'.replace(',', 'X').replace('.', ',').replace('X', '.')


def normalizar_serie(serie: pd.Series, base_100: bool = False) -> pd.Series:
    valida = serie.dropna()
    if valida.empty or valida.iloc[0] == 0:
        return pd.Series(dtype=float, index=serie.index)
    fator = serie / valida.iloc[0]
    return fator * 100 if base_100 else fator - 1


def estilizar_grafico(
    fig: go.Figure,
    *,
    titulo: str | None = None,
    altura: int = 380,
    legenda_topo: bool = True,
    mostrar_legenda: bool = True,
    hovermode: str | None = 'x unified',
    eixo_x: str | None = None,
    eixo_y: str | None = None,
    formato_x: str | None = None,
    formato_y: str | None = None,
) -> go.Figure:
    """Aplica padrão visual consistente (tema escuro, fundo transparente, grade sutil)."""
    margem_topo = 58 if (titulo and legenda_topo and mostrar_legenda) else (44 if titulo else 24)
    layout = {
        'height': altura,
        'paper_bgcolor': 'rgba(0,0,0,0)',
        'plot_bgcolor': 'rgba(0,0,0,0)',
        'margin': {'l': 12, 'r': 12, 't': margem_topo, 'b': 16},
        'showlegend': mostrar_legenda,
        'hoverlabel': {
            'bgcolor': '#161b22',
            'bordercolor': 'rgba(255,255,255,0.15)',
            'font': {'color': '#f0f4f8'},
        },
        'xaxis': {'title': eixo_x, 'showgrid': False, 'zeroline': False},
        'yaxis': {'title': eixo_y, 'gridcolor': COR_GRADE, 'zeroline': False},
    }
    if titulo is not None:
        layout['title'] = {'text': titulo, 'font': {'size': 15, 'color': '#f0f4f8'}, 'x': 0, 'xanchor': 'left'}
    if hovermode is not None:
        layout['hovermode'] = hovermode
    if mostrar_legenda and legenda_topo:
        layout['legend'] = {
            'orientation': 'h', 'yanchor': 'bottom', 'y': 1.02, 'xanchor': 'right', 'x': 1, 'title_text': None
        }
    if formato_x:
        layout['xaxis']['tickformat'] = formato_x
    if formato_y:
        layout['yaxis']['tickformat'] = formato_y
    fig.update_layout(**layout)
    return fig


def botao_csv(df: pd.DataFrame, nome_arquivo: str, key: str, rotulo: str = 'Exportar CSV') -> None:
    nome_limpo = re.sub(r'[^a-zA-Z0-9._-]+', '_', nome_arquivo)
    st.download_button(
        rotulo,
        data=df.to_csv(sep=';', decimal=',').encode('utf-8-sig'),
        file_name=nome_limpo,
        mime='text/csv',
        key=key,
    )


def calcular_intervalo_atalho(atalho: str, data_min: date, data_max: date) -> tuple[date, date]:
    fim_ts = pd.Timestamp(data_max)
    min_ts = pd.Timestamp(data_min)
    mapa = {
        '6M': fim_ts - pd.DateOffset(months=6),
        '1A': fim_ts - pd.DateOffset(years=1),
        '2A': fim_ts - pd.DateOffset(years=2),
        '3A': fim_ts - pd.DateOffset(years=3),
        '5A': fim_ts - pd.DateOffset(years=5),
        'YTD': pd.Timestamp(year=fim_ts.year, month=1, day=1),
        'Tudo': min_ts,
    }
    ini_ts = max(min_ts, mapa.get(atalho, min_ts))
    return ini_ts.date(), data_max


# ---------------------------------------------------------------------------------------------------------------------
# Sidebar e cabeçalho
# ---------------------------------------------------------------------------------------------------------------------
def render_sidebar(df_cotas: pd.DataFrame, df_carteiras: pd.DataFrame) -> tuple[str, str, pd.Timestamp, pd.Timestamp]:
    data_min_cota = df_cotas['data'].min().date()
    data_max_cota = df_cotas['data'].max().date()
    data_min_cda = df_carteiras['data'].min()
    data_max_cda = df_carteiras['data'].max()

    st.sidebar.markdown('### 📊 Fundos de Investimento')

    st.sidebar.markdown('**Benchmark**')
    opcoes_bench = list(dados.FUNDOS_POR_BENCHMARK)
    benchmark_grupo = (
        st.sidebar.segmented_control(
            'Benchmark',
            opcoes_bench,
            default=opcoes_bench[0],
            format_func=lambda b: f'{b} ({len(dados.FUNDOS_POR_BENCHMARK[b])})',
            key='benchmark_sel',
            label_visibility='collapsed',
            width='stretch',
        )
        or opcoes_bench[0]
    )

    tipo_grupo = dados.TIPO_POR_BENCHMARK[benchmark_grupo]
    rotulo_grupo = 'Previdência' if tipo_grupo == 'Previdência' else 'FIAs'
    fundos_grupo = list(dados.FUNDOS_POR_BENCHMARK[benchmark_grupo])
    fundo = st.sidebar.radio(
        f'{rotulo_grupo} — Benchmark {benchmark_grupo}',
        fundos_grupo,
        key=f'fundo_sel_{benchmark_grupo}',
    )
    inicio_fundo = df_cotas.loc[df_cotas['fundo'] == fundo, 'data'].min()
    inicio_fundo_txt = f' · desde {inicio_fundo:%d/%m/%Y}' if pd.notna(inicio_fundo) else ''
    st.sidebar.markdown(
        f"<div style='display:flex;align-items:center;gap:0.45rem;margin:-0.35rem 0 0.75rem 0;'>"
        f"<span class='ponto-cor' style='background:{CORES[fundo]};'></span>"
        f"<span style='font-size:0.82rem;color:#94a3b8;'>CNPJ {dados.FUNDOS[fundo]}{inicio_fundo_txt}</span>"
        f"</div>",
        unsafe_allow_html=True,
    )

    st.sidebar.divider()
    st.sidebar.markdown('**Período de análise**')

    if 'periodo_atalho' not in st.session_state:
        st.session_state['periodo_atalho'] = 'Tudo'
    if 'periodo_datas' not in st.session_state:
        st.session_state['periodo_datas'] = (data_min_cota, data_max_cota)

    def _on_atalho_change() -> None:
        escolhido = st.session_state.get('periodo_atalho') or 'Tudo'
        st.session_state['periodo_atalho'] = escolhido
        if escolhido != 'Custom':
            st.session_state['periodo_datas'] = calcular_intervalo_atalho(
                escolhido, data_min_cota, data_max_cota
            )

    def _on_datas_change() -> None:
        st.session_state['periodo_atalho'] = 'Custom'

    st.sidebar.segmented_control(
        'Atalho de período',
        ATALHOS_PERIODO,
        key='periodo_atalho',
        on_change=_on_atalho_change,
        label_visibility='collapsed',
        width='stretch',
    )

    periodo = st.sidebar.date_input(
        'Intervalo',
        min_value=data_min_cota,
        max_value=data_max_cota,
        format='DD/MM/YYYY',
        key='periodo_datas',
        on_change=_on_datas_change,
        label_visibility='collapsed',
    )
    if isinstance(periodo, (list, tuple)) and len(periodo) == 2:
        inicio, fim = pd.Timestamp(periodo[0]), pd.Timestamp(periodo[1])
    else:
        inicio, fim = pd.Timestamp(data_min_cota), pd.Timestamp(data_max_cota)

    st.sidebar.divider()
    with st.sidebar.container(border=True):
        st.markdown('**Cobertura da base**')
        st.caption(
            f'Cotas: `{data_min_cota:%d/%m/%Y}` a `{data_max_cota:%d/%m/%Y}`  \n'
            f'Carteiras (CDA): `{data_min_cda:%m/%Y}` a `{data_max_cda:%m/%Y}`  \n'
            'Fonte: CVM (inf_diario e CDA), B3 (COTAHIST), Yahoo Finance '
            '(IBOV via ^BVSP e SMLL via proxy SMAL11.SA) e BCB (CDI).'
        )
        if st.button('Recarregar dados', width='stretch', help='Limpa o cache e relê os arquivos locais.'):
            st.cache_data.clear()
            st.rerun()

    return benchmark_grupo, fundo, inicio, fim


def render_cabecalho(benchmark_grupo: str, fundo: str, inicio: pd.Timestamp, fim: pd.Timestamp) -> None:
    cor_fundo = CORES[fundo]
    cor_bench = CORES[benchmark_grupo]
    tipo_grupo = dados.TIPO_POR_BENCHMARK[benchmark_grupo]
    st.markdown(
        f"""
        <div class="cabecalho-app">
            <div>
                <p class="cabecalho-titulo">Análise de Fundos de Investimento</p>
                <p class="cabecalho-subtitulo">Rentabilidade, risco, atribuição de desempenho e composição de carteira (CVM/B3)</p>
            </div>
            <div class="cabecalho-badges">
                <span class="badge-pill">
                    <span class="ponto-cor" style="background:{cor_bench};"></span>
                    {tipo_grupo} · <strong>{benchmark_grupo}</strong>
                </span>
                <span class="badge-pill">
                    <span class="ponto-cor" style="background:{cor_fundo};"></span>
                    Fundo ativo: <strong>{fundo}</strong>
                </span>
                <span class="badge-pill">
                    📅 {inicio:%d/%m/%Y} a {fim:%d/%m/%Y}
                </span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------------------------------------------------
# Aba 1: Visão geral - comparação dos fundos
# ---------------------------------------------------------------------------------------------------------------------
def render_visao_geral(
    benchmark_grupo: str,
    df_cotas: pd.DataFrame,
    df_bench: pd.DataFrame,
    df_carteiras: pd.DataFrame,
    inicio: pd.Timestamp,
    fim: pd.Timestamp,
) -> None:
    eh_grupo_prev = dados.TIPO_POR_BENCHMARK[benchmark_grupo] == 'Previdência'
    rotulo_grupo = f'Previdência {benchmark_grupo}' if eh_grupo_prev else f'FIAs {benchmark_grupo}'

    col_esc_tit, col_esc = st.columns([3, 2], vertical_alignment='center')
    col_esc_tit.markdown(f'#### Grupo selecionado: {rotulo_grupo}')
    escopo = (
        col_esc.segmented_control(
            'Escopo de comparação',
            ['grupo', 'todos'],
            default='grupo',
            format_func=lambda x: f'{rotulo_grupo} ({len(dados.FUNDOS_POR_BENCHMARK[benchmark_grupo])})'
            if x == 'grupo' else f'Todos os fundos ({len(dados.FUNDOS)})',
            key=f'geral_escopo_{benchmark_grupo}',
            label_visibility='collapsed',
            width='stretch',
        )
        or 'grupo'
    )

    fundos_escopo = (
        list(dados.FUNDOS_POR_BENCHMARK[benchmark_grupo])
        if escopo == 'grupo'
        else list(dados.FUNDOS)
    )
    benchmarks_escopo = (
        [benchmark_grupo] if escopo == 'grupo' else list(dados.FUNDOS_POR_BENCHMARK)
    )
    benchmarks_com_cdi = list(dict.fromkeys(benchmarks_escopo + ['CDI']))

    linhas_metricas = []
    retornos_diarios = {}
    cotas_periodo = {}

    for nome in fundos_escopo:
        cota = serie_cota(nome).loc[inicio:fim]
        if len(cota) < 2:
            continue
        bench_nome = dados.BENCHMARK_DO_FUNDO[nome]
        cotas_periodo[nome] = cota
        m = dados.metricas(cota, df_bench, benchmark=bench_nome)
        mb = dados.metricas_benchmark(cota, df_bench, benchmark=bench_nome)
        retornos_diarios[nome] = cota.pct_change()

        pl = df_cotas[(df_cotas['fundo'] == nome) & (df_cotas['data'] <= fim)].set_index('data')['pl'].dropna()
        carteira = df_carteiras[(df_carteiras['fundo'] == nome) & (df_carteiras['data'] <= fim)]
        if carteira.empty:
            acoes_liq = float('nan')
            deb_pct = float('nan')
        else:
            ultima = carteira[carteira['data'] == carteira['data'].max()]
            acoes_liq = ultima.loc[ultima['classe'].str.startswith('Ações'), 'peso'].sum()
            deb_pct = ultima.loc[ultima['classe'] == 'Debêntures', 'peso'].sum()

        linha = {'Fundo': nome}
        if escopo == 'todos':
            linha['Benchmark'] = bench_nome
        if escopo == 'grupo' and eh_grupo_prev:
            linha.update({
                'PL no fim do período': pl.iloc[-1] if len(pl) else float('nan'),
                'Retorno': m['Retorno no período'],
                'Retorno anualizado': m['Retorno anualizado'],
                '% do CDI': mb['% do CDI'],
                'Volatilidade': m['Volatilidade anual'],
                'Sharpe': m['Sharpe'],
                'Sortino': mb['Sortino'],
                'Drawdown máx.': m['Drawdown máximo'],
                'Debêntures (% PL)': deb_pct,
            })
        else:
            linha.update({
                'PL no fim do período': pl.iloc[-1] if len(pl) else float('nan'),
                'Retorno': m['Retorno no período'],
                'Retorno anualizado': m['Retorno anualizado'],
                'Volatilidade': m['Volatilidade anual'],
                'Sharpe': m['Sharpe'],
                'Sortino': mb['Sortino'],
                'Drawdown máx.': m['Drawdown máximo'],
                'Beta': m['Beta'] if bench_nome != 'CDI' else float('nan'),
                'Alfa anual': mb['Alfa anual'] if bench_nome != 'CDI' else float('nan'),
                'Information ratio': mb['Information ratio'],
                'Ações líquido (% PL)': acoes_liq,
            })
            if escopo == 'todos':
                linha['Debêntures (% PL)'] = deb_pct
        linhas_metricas.append(linha)

    bench = df_bench.loc[inicio:fim].dropna(how='all')
    ret_bench_ref = (
        (bench[benchmark_grupo].iloc[-1] / bench[benchmark_grupo].iloc[0] - 1)
        if len(bench) >= 2 and benchmark_grupo in bench
        else float('nan')
    )
    ret_cdi = (bench['CDI'].iloc[-1] / bench['CDI'].iloc[0] - 1) if len(bench) >= 2 else float('nan')

    # Faixa de KPIs rápidos do período
    if linhas_metricas:
        df_metricas = pd.DataFrame(linhas_metricas).set_index('Fundo')
        melhor_ret = df_metricas['Retorno'].idxmax()
        bench_melhor = dados.BENCHMARK_DO_FUNDO[melhor_ret]
        ret_bench_melhor = (
            (bench[bench_melhor].iloc[-1] / bench[bench_melhor].iloc[0] - 1)
            if len(bench) >= 2 and bench_melhor in bench
            else float('nan')
        )
        melhor_sharpe = df_metricas['Sharpe'].dropna().idxmax() if df_metricas['Sharpe'].notna().any() else None
        k1, k2, k3, k4 = st.columns(4)
        k1.metric(
            'Maior retorno no período',
            f'{melhor_ret} ({fmt_pct(df_metricas.loc[melhor_ret, "Retorno"])})',
            fmt_delta_pct(df_metricas.loc[melhor_ret, 'Retorno'], ret_bench_melhor, f'vs {bench_melhor}'),
            border=True,
        )
        k2.metric(
            'Melhor Sharpe no período',
            f'{melhor_sharpe} ({fmt_num(df_metricas.loc[melhor_sharpe, "Sharpe"])})' if melhor_sharpe else '-',
            f'Vol: {fmt_pct(df_metricas.loc[melhor_sharpe, "Volatilidade"])}' if melhor_sharpe else None,
            delta_color='off',
            border=True,
        )
        if benchmark_grupo == 'CDI':
            pct_cdi_melhor = (
                df_metricas.loc[melhor_ret, '% do CDI']
                if '% do CDI' in df_metricas.columns
                else dados._div(df_metricas.loc[melhor_ret, 'Retorno'], ret_cdi)
            )
            k3.metric('CDI no período', fmt_pct(ret_cdi), f'{len(bench)} pregões', delta_color='off', border=True)
            k4.metric('Maior % do CDI', fmt_pct(pct_cdi_melhor, 0), melhor_ret, delta_color='off', border=True)
        else:
            k3.metric(f'{benchmark_grupo} no período', fmt_pct(ret_bench_ref), f'{len(bench)} pregões', delta_color='off', border=True)
            k4.metric(
                'CDI no período',
                fmt_pct(ret_cdi),
                fmt_delta_pct(ret_bench_ref, ret_cdi, f'{benchmark_grupo} vs CDI'),
                delta_color='off',
                border=True,
            )
    else:
        df_metricas = pd.DataFrame()
        st.warning('Nenhum fundo tem cotas suficientes no período selecionado.')

    # Card principal: gráfico comparativo + tabela de métricas
    with st.container(border=True):
        col_tit, col_modo = st.columns([3, 2], vertical_alignment='center')
        col_tit.markdown(f'#### Comparação entre os fundos ({inicio:%d/%m/%Y} a {fim:%d/%m/%Y})')
        modo_grafico = (
            col_modo.segmented_control(
                'Visualização',
                ['Retorno acumulado', 'Base 100', 'Drawdown'],
                default='Retorno acumulado',
                key='geral_modo_grafico',
                label_visibility='collapsed',
                width='stretch',
            )
            or 'Retorno acumulado'
        )

        opcoes_series = fundos_escopo + benchmarks_com_cdi
        fundos_visiveis = st.pills(
            'Séries exibidas',
            opcoes_series,
            selection_mode='multi',
            default=opcoes_series,
            key=f'geral_series_{escopo}_{benchmark_grupo}',
            label_visibility='collapsed',
        )

        if cotas_periodo or len(bench) >= 2:
            fig = go.Figure()
            for nome, cota in cotas_periodo.items():
                if nome not in fundos_visiveis:
                    continue
                if modo_grafico == 'Drawdown':
                    y = dados.drawdown(cota)
                else:
                    y = normalizar_serie(cota, base_100=(modo_grafico == 'Base 100'))
                fig.add_trace(
                    go.Scatter(x=cota.index, y=y, name=nome, line={'color': CORES[nome], 'width': 2.2})
                )

            if len(bench) >= 2:
                bench_cols = (
                    [c for c in benchmarks_escopo if c != 'CDI']
                    if modo_grafico == 'Drawdown'
                    else benchmarks_com_cdi
                )
                for col in bench_cols:
                    if col not in fundos_visiveis or col not in bench:
                        continue
                    y_b = (
                        dados.drawdown(bench[col])
                        if modo_grafico == 'Drawdown'
                        else normalizar_serie(bench[col], base_100=(modo_grafico == 'Base 100'))
                    )
                    fig.add_trace(
                        go.Scatter(
                            x=bench.index, y=y_b, name=col,
                            line={'color': CORES[col], 'dash': 'dash', 'width': 1.8},
                        )
                    )

            ref_y = 100 if modo_grafico == 'Base 100' else 0
            fig.add_hline(y=ref_y, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
            estilizar_grafico(
                fig,
                altura=430,
                eixo_y=modo_grafico,
                formato_y='.0f' if modo_grafico == 'Base 100' else '.0%',
            )
            st.plotly_chart(fig, width='stretch')

        if not df_metricas.empty:
            formatos_metricas = {
                'PL no fim do período': fmt_mi,
                'Retorno': fmt_pct,
                'Retorno anualizado': fmt_pct,
                '% do CDI': lambda x: fmt_pct(x, 0),
                'Volatilidade': fmt_pct,
                'Sharpe': fmt_num,
                'Sortino': fmt_num,
                'Drawdown máx.': fmt_pct,
                'Beta': fmt_num,
                'Alfa anual': fmt_pct,
                'Information ratio': fmt_num,
                'Ações líquido (% PL)': fmt_pct,
                'Debêntures (% PL)': fmt_pct,
            }
            st.dataframe(
                df_metricas.style.format({k: v for k, v in formatos_metricas.items() if k in df_metricas.columns}),
                width='stretch',
            )
            c_cap, c_dl = st.columns([5, 1], vertical_alignment='center')
            if escopo == 'grupo' and eh_grupo_prev:
                c_cap.caption(
                    'Sharpe e Sortino calculados contra o CDI. PL na última cota até o fim do período. '
                    '"Debêntures (% PL)" considera o último CDA até o fim do período.'
                )
            else:
                nota_bench = (
                    f'contra o {benchmark_grupo}'
                    if escopo == 'grupo'
                    else 'contra o benchmark de cada fundo (IBOV, SMLL ou CDI)'
                )
                c_cap.caption(
                    f'Sharpe e Sortino calculados contra o CDI; beta, alfa e information ratio {nota_bench}. '
                    'PL na última cota até o fim do período. '
                    '"Ações líquido" = ações compradas - vendidas no último CDA até o fim do período.'
                )
            with c_dl:
                botao_csv(
                    df_metricas,
                    f'comparacao_fundos_{escopo}_{benchmark_grupo.lower()}_{inicio:%Y%m%d}_{fim:%Y%m%d}.csv',
                    key=f'csv_geral_{escopo}_{benchmark_grupo}',
                )

    # Retornos em janelas padrão
    with st.container(border=True):
        st.markdown(f'#### Retornos em janelas padrão (até {fim:%d/%m/%Y})')
        inicio_cotas = df_cotas['data'].min()
        janelas = pd.DataFrame(
            {nome: dados.retornos_janelas(serie_cota(nome), fim) for nome in fundos_escopo}
            | {col: dados.retornos_janelas(df_bench.loc[inicio_cotas:, col], fim) for col in benchmarks_com_cdi}
        ).T
        cols_grad = janelas.columns[janelas.loc[fundos_escopo].notna().any()]
        styler_jan = janelas.style.format(fmt_pct)
        if len(cols_grad) > 0:
            styler_jan = styler_jan.background_gradient(
                cmap='RdYlGn', axis=0, subset=pd.IndexSlice[fundos_escopo, cols_grad]
            )
        st.dataframe(styler_jan, width='stretch')
        st.caption(
            f'As janelas ignoram a data inicial do período. "Desde o início" começa em {inicio_cotas:%d/%m/%Y}, '
            'primeira cota da base. Cores comparam os fundos dentro de cada janela.'
        )

    # Correlação e ativos em comum lado a lado
    col_corr, col_comum = st.columns([5, 6])

    with col_corr, st.container(border=True):
        st.markdown('#### Correlação entre os fundos')
        df_ret = pd.DataFrame(retornos_diarios)
        if not df_ret.empty:
            for col_b in benchmarks_escopo:
                if col_b != 'CDI' and col_b in df_bench:
                    df_ret[col_b] = df_bench[col_b].pct_change().reindex(df_ret.index)
        df_ret_limpo = df_ret.dropna()
        if len(df_ret_limpo) < 20 or df_ret_limpo.shape[1] < 2:
            st.info('Período curto demais para calcular as correlações (mínimo de 20 pregões em comum).')
        else:
            corr = df_ret_limpo.corr()
            fig = px.imshow(
                corr, text_auto='.2f', zmin=0, zmax=1,
                color_continuous_scale='Teal', aspect='auto',
            )
            estilizar_grafico(fig, altura=420, mostrar_legenda=False, hovermode=None)
            fig.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig, width='stretch')
        st.caption(
            'Retornos diários no período. Correlação alta = pouca diversificação ao combinar os fundos; '
            'diferenças de marcação diária podem atenuar levemente os valores.'
        )

    with col_comum, st.container(border=True):
        classe_comum = 'Debêntures' if (escopo == 'grupo' and eh_grupo_prev) else 'Ações (comprado)'
        titulo_comum = 'Debêntures em comum (último CDA)' if classe_comum == 'Debêntures' else 'Ações em comum (último CDA)'
        c_tit, c_min = st.columns([3, 2], vertical_alignment='center')
        c_tit.markdown(f'#### {titulo_comum}')
        opcoes_min = [n for n in [2, 3, 4] if n <= len(fundos_escopo)]
        if len(opcoes_min) > 1:
            min_fundos = c_min.segmented_control(
                'Mínimo de fundos',
                opcoes_min,
                default=2,
                format_func=lambda n: f'{n}+ fundos',
                key=f'geral_min_fundos_{escopo}_{benchmark_grupo}',
                label_visibility='collapsed',
                width='stretch',
            ) or 2
        else:
            min_fundos = 2

        ativos_comum = df_carteiras[
            (df_carteiras['classe'] == classe_comum)
            & (df_carteiras['fundo'].isin(fundos_escopo))
        ]
        if ativos_comum.empty:
            df_comum = pd.DataFrame()
        else:
            ativos_comum = ativos_comum[ativos_comum['data'] == ativos_comum.groupby('fundo')['data'].transform('max')]
            df_comum = ativos_comum.pivot_table(index='ativo', columns='fundo', values='peso', aggfunc='sum')
            df_comum = df_comum[df_comum.notna().sum(axis=1) >= min_fundos]
            df_comum = (
                df_comum.assign(
                    **{'Nº de fundos': df_comum.notna().sum(axis=1)},
                    _soma=df_comum.sum(axis=1),
                )
                .sort_values(['Nº de fundos', '_soma'], ascending=False)
                .drop(columns='_soma')
            )

        if df_comum.empty:
            rotulo_vazio = 'debênture' if classe_comum == 'Debêntures' else 'ação comprada'
            st.info(f'Nenhuma {rotulo_vazio} em comum em {min_fundos} ou mais fundos.')
        else:
            cols_fundos = [c for c in df_comum.columns if c != 'Nº de fundos']
            st.dataframe(
                df_comum.style.format(fmt_pct, subset=cols_fundos)
                .background_gradient(cmap='Greens', subset=cols_fundos, axis=None),
                width='stretch',
                height=420,
            )
        st.caption('Posições na última carteira disponível de cada fundo, ordenadas por sobreposição e soma dos pesos.')


# ---------------------------------------------------------------------------------------------------------------------
# Aba 2: Rentabilidade do fundo selecionado
# ---------------------------------------------------------------------------------------------------------------------
def render_rentabilidade(
    fundo: str,
    df_cotas: pd.DataFrame,
    df_bench: pd.DataFrame,
    inicio: pd.Timestamp,
    fim: pd.Timestamp,
) -> None:
    cota_completa = serie_cota(fundo)
    cota = cota_completa.loc[inicio:fim]
    if len(cota) < 2:
        st.warning('Sem cotas suficientes no período selecionado.')
        return

    bench_nome = dados.BENCHMARK_DO_FUNDO[fundo]
    eh_cdi = bench_nome == 'CDI'
    m = dados.metricas(cota, df_bench, benchmark=bench_nome)
    mb = dados.metricas_benchmark(cota, df_bench, benchmark=bench_nome)

    # KPIs principais (grade simétrica 4x2 com bordas)
    st.markdown(f'#### {fundo} — resumo de retorno e risco ({inicio:%d/%m/%Y} a {fim:%d/%m/%Y})')
    spark = ((cota / cota.iloc[0] - 1) * 100).tolist()
    passo_spark = max(1, len(spark) // 60)
    spark_amostra = spark[::passo_spark]

    r1 = st.columns(4)
    r1[0].metric(
        'Retorno no período',
        fmt_pct(m['Retorno no período']),
        fmt_delta_pct(m['Retorno no período'], m['Benchmark no período'], f'vs {bench_nome}'),
        border=True,
        chart_data=spark_amostra,
        chart_type='area',
    )
    if eh_cdi:
        r1[1].metric(
            'Retorno anualizado',
            fmt_pct(m['Retorno anualizado']),
            f"{fmt_pct(mb['% do CDI'], 0)} do CDI (período)",
            delta_color='off',
            border=True,
        )
    else:
        r1[1].metric(
            'Retorno anualizado',
            fmt_pct(m['Retorno anualizado']),
            fmt_delta_pct(m['Retorno no período'], m['CDI no período'], 'vs CDI (período)'),
            border=True,
        )
    r1[2].metric('Volatilidade anual', fmt_pct(m['Volatilidade anual']), border=True)
    r1[3].metric('Sharpe', fmt_num(m['Sharpe']), help='Retorno anualizado excedente ao CDI / volatilidade anual.', border=True)

    r2 = st.columns(4)
    r2[0].metric('Drawdown máximo', fmt_pct(m['Drawdown máximo']), border=True)
    if eh_cdi:
        r2[1].metric('% do CDI (período)', fmt_pct(mb['% do CDI'], 0), border=True)
        r2[2].metric(
            'Excesso anual vs CDI',
            fmt_pct(mb['Excesso anual vs CDI'], sinal=True),
            help='Diferença entre o retorno anualizado do fundo e o CDI anualizado no período.',
            border=True,
        )
    else:
        r2[1].metric(f'Beta vs {bench_nome}', fmt_num(m['Beta']), border=True)
        r2[2].metric(f'Correlação vs {bench_nome}', fmt_num(m['Correlação']), border=True)
    r2[3].metric(
        'Meses acima do CDI',
        fmt_pct(m['% meses acima do CDI']),
        f"{fmt_pct(m['% meses abaixo do CDI'])} abaixo do CDI",
        delta_color='off',
        border=True,
    )

    # Contra o benchmark e Risco de cauda em duas colunas de cards agrupados
    col_bench, col_cauda = st.columns(2)
    with col_bench, st.container(border=True):
        st.markdown(f'**Contra o {bench_nome}**')
        if eh_cdi:
            b1 = st.columns(3)
            b1[0].metric(
                'Excesso anual vs CDI', fmt_pct(mb['Excesso anual vs CDI'], sinal=True),
                help='Retorno anualizado do fundo menos o CDI anualizado no período.',
                border=True,
            )
            b1[1].metric(
                'Tracking error', fmt_pct(mb['Tracking error']),
                help='Volatilidade anual da diferença diária entre o fundo e o CDI.',
                border=True,
            )
            b1[2].metric(
                'Information ratio', fmt_num(mb['Information ratio']),
                help='Retorno ativo anualizado (fundo - CDI) / tracking error.',
                border=True,
            )
            b2 = st.columns(2)
            b2[0].metric('CDI no período', fmt_pct(m['CDI no período']), border=True)
            b2[1].metric('% do CDI no período', fmt_pct(mb['% do CDI'], 0), border=True)
        else:
            b1 = st.columns(3)
            b1[0].metric(
                'Alfa anual', fmt_pct(mb['Alfa anual']),
                help=f'Alfa de Jensen: retorno acima do CDI não explicado pelo beta ao {bench_nome} (anualizado).',
                border=True,
            )
            b1[1].metric(
                'Tracking error', fmt_pct(mb['Tracking error']),
                help=f'Volatilidade anual da diferença diária entre o fundo e o {bench_nome}.',
                border=True,
            )
            b1[2].metric(
                'Information ratio', fmt_num(mb['Information ratio']),
                help=f'Retorno ativo anualizado (fundo - {bench_nome}) / tracking error.',
                border=True,
            )
            b2 = st.columns(2)
            b2[0].metric(
                'Captura de alta', fmt_pct(mb['Captura de alta'], 0),
                help=f'Nos meses de alta do {bench_nome}: retorno médio geométrico do fundo / {bench_nome} (>100% = sobe mais).',
                border=True,
            )
            b2[1].metric(
                'Captura de baixa', fmt_pct(mb['Captura de baixa'], 0),
                help=f'Nos meses de queda do {bench_nome}: retorno médio geométrico do fundo / {bench_nome} (<100% = cai menos).',
                border=True,
            )

    with col_cauda, st.container(border=True):
        st.markdown('**Risco de cauda**')
        c1 = st.columns(3)
        c1[0].metric(
            'Sortino', fmt_num(mb['Sortino']),
            help='Como o Sharpe, mas só a volatilidade dos dias abaixo do CDI entra no denominador.',
            border=True,
        )
        c1[1].metric('Melhor mês', fmt_pct(mb['Melhor mês']), border=True)
        c1[2].metric('Pior mês', fmt_pct(mb['Pior mês']), border=True)
        c2 = st.columns(2)
        c2[0].metric(
            'VaR 95% (1 dia)', fmt_pct(mb['VaR 95% (1 dia)']),
            help='Histórico: em 95% dos dias a perda foi menor que isso.',
            border=True,
        )
        c2[1].metric(
            'CVaR 95% (1 dia)', fmt_pct(mb['CVaR 95% (1 dia)']),
            help='Perda média nos 5% piores dias.',
            border=True,
        )

    # Retornos em janelas padrão
    with st.container(border=True):
        st.markdown(f'#### Retornos em janelas padrão (até {cota.index[-1]:%d/%m/%Y})')
        bench_desde_inicio = df_bench.loc[cota_completa.index[0]:]
        dados_janelas = {fundo: dados.retornos_janelas(cota_completa, fim)}
        for col_j in dict.fromkeys([bench_nome, 'CDI']):
            dados_janelas[col_j] = dados.retornos_janelas(bench_desde_inicio[col_j], fim)
        janelas = pd.DataFrame(dados_janelas).T
        janelas.loc[f'Fundo - {bench_nome} (p.p.)'] = janelas.loc[fundo] - janelas.loc[bench_nome]
        cdi_valido = janelas.loc['CDI'].replace(0, np.nan)
        janelas.loc['Fundo / CDI'] = (janelas.loc[fundo] / cdi_valido).replace([np.inf, -np.inf], np.nan)
        st.dataframe(
            janelas.style.format(fmt_pct).format(
                lambda x: fmt_pct(x, 0), subset=pd.IndexSlice[['Fundo / CDI'], :]
            ),
            width='stretch',
        )
        st.caption(
            'As janelas terminam no fim do período escolhido e ignoram a data inicial. '
            '"Desde o início" começa na primeira cota disponível do fundo.'
        )

    # Retorno acumulado
    bench = df_bench.reindex(cota.index).ffill().bfill()
    with st.container(border=True):
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=cota.index, y=normalizar_serie(cota), name=fundo,
                line={'color': CORES[fundo], 'width': 2.4},
            )
        )
        for col in dict.fromkeys([bench_nome, 'CDI']):
            if col in bench and bench[col].notna().any():
                fig.add_trace(
                    go.Scatter(
                        x=bench.index, y=normalizar_serie(bench[col]), name=col,
                        line={'color': CORES[col], 'dash': 'dash', 'width': 1.8},
                    )
                )
        fig.add_hline(y=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
        estilizar_grafico(fig, titulo='Retorno acumulado', altura=400, formato_y='.0%')
        st.plotly_chart(fig, width='stretch')

    # Drawdown e gráfico complementar (Beta rolante para FIAs ou % do CDI móvel 12m para Previdência)
    moveis = dados.janelas_moveis(cota_completa, df_bench[bench_nome]).loc[inicio:fim]
    col_dd, col_dir = st.columns(2)
    with col_dd, st.container(border=True):
        dd = dados.drawdown(cota)
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=dd.index, y=dd, name=fundo, fill='tozeroy',
                line={'color': CORES[fundo], 'width': 2},
            )
        )
        if not eh_cdi and bench_nome in bench and bench[bench_nome].notna().any():
            dd_bench = dados.drawdown(bench[bench_nome])
            fig.add_trace(
                go.Scatter(
                    x=dd_bench.index, y=dd_bench, name=bench_nome,
                    line={'color': CORES[bench_nome], 'dash': 'dash', 'width': 1.6},
                )
            )
        estilizar_grafico(fig, titulo='Drawdown', altura=340, formato_y='.0%')
        st.plotly_chart(fig, width='stretch')

    with col_dir, st.container(border=True):
        if eh_cdi:
            if moveis.empty:
                st.info('% do CDI em 12 meses precisa de pelo menos 252 pregões de histórico.')
            else:
                pct_cdi_12m = (
                    moveis['Retorno fundo'] / moveis['Retorno benchmark'].replace(0, np.nan)
                ).replace([np.inf, -np.inf], np.nan).dropna()
                fig = go.Figure(
                    go.Scatter(
                        x=pct_cdi_12m.index, y=pct_cdi_12m.values, name='% do CDI (12m)',
                        line={'color': CORES[fundo], 'width': 2.2},
                    )
                )
                fig.add_hline(y=1.0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
                estilizar_grafico(
                    fig, titulo='% do CDI em 12 meses (janela móvel)',
                    altura=340, mostrar_legenda=False, formato_y='.0%',
                )
                st.plotly_chart(fig, width='stretch')
        else:
            # Usa a série completa antes de fatiar o período, para a janela de 63 pregões começar cheia
            beta = dados.beta_rolante(cota_completa, df_bench[bench_nome]).loc[inicio:fim]
            if beta.empty:
                st.info('Beta rolante precisa de pelo menos 63 pregões de histórico.')
            else:
                fig = go.Figure(
                    go.Scatter(
                        x=beta.index, y=beta.values, name='Beta (63d)',
                        line={'color': CORES[fundo], 'width': 2.2},
                    )
                )
                fig.add_hline(y=1.0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
                estilizar_grafico(
                    fig, titulo=f'Beta rolante (63 pregões) vs {bench_nome}',
                    altura=340, mostrar_legenda=False, eixo_y='Beta',
                )
                st.plotly_chart(fig, width='stretch')

    # Janelas móveis de 12 meses
    if moveis.empty:
        st.info('Janelas móveis de 12 meses precisam de pelo menos 252 pregões de histórico.')
    else:
        col_ret12, col_vol12 = st.columns(2)
        for col_ui, tipo in [(col_ret12, 'Retorno'), (col_vol12, 'Volatilidade')]:
            with col_ui, st.container(border=True):
                fig = go.Figure()
                fig.add_trace(
                    go.Scatter(
                        x=moveis.index, y=moveis[f'{tipo} fundo'], name=fundo,
                        line={'color': CORES[fundo], 'width': 2.2},
                    )
                )
                fig.add_trace(
                    go.Scatter(
                        x=moveis.index, y=moveis[f'{tipo} benchmark'], name=bench_nome,
                        line={'color': CORES[bench_nome], 'dash': 'dash', 'width': 1.6},
                    )
                )
                if tipo == 'Retorno':
                    fig.add_hline(y=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
                estilizar_grafico(fig, titulo=f'{tipo} em 12 meses (janela móvel)', altura=340, formato_y='.0%')
                st.plotly_chart(fig, width='stretch')

    # Tabela mensal
    with st.container(border=True):
        c_tit, c_dl = st.columns([5, 1], vertical_alignment='center')
        c_tit.markdown('#### Rentabilidade mensal')
        tabela = dados.tabela_rentabilidade(cota, df_bench, benchmark=bench_nome)
        with c_dl:
            botao_csv(tabela, f'rentabilidade_mensal_{fundo.lower()}.csv', key=f'csv_rent_{fundo}')
        cols_meses = [c for c in tabela.columns if 'no ano' not in c and c != 'Acumulado']
        styler_tab = tabela.style.format(fmt_pct)
        if '% CDI no ano' in tabela.columns:
            styler_tab = styler_tab.format(lambda x: fmt_pct(x, 0), subset=['% CDI no ano'])
        if cols_meses:
            lim_grad = 0.025 if eh_cdi else 0.1
            styler_tab = styler_tab.background_gradient(cmap='RdYlGn', vmin=-lim_grad, vmax=lim_grad, subset=cols_meses)
        st.dataframe(styler_tab, width='stretch')
        st.caption(
            'Mensal: última cota do mês vs. última cota do mês anterior. O primeiro mês conta a partir da data '
            'inicial do período. "Acumulado": retorno composto desde o início do período até o fim de cada ano.'
        )

    # Captação líquida e PL
    fluxo = df_cotas[(df_cotas['fundo'] == fundo) & df_cotas['data'].between(inicio, fim)].set_index('data')
    if not fluxo.empty:
        with st.container(border=True):
            fluxo_mensal = (fluxo['captacao'] - fluxo['resgate']).groupby(fluxo.index.to_period('M')).sum()
            fig = go.Figure()
            fig.add_trace(
                go.Bar(
                    x=fluxo_mensal.index.to_timestamp('M'),
                    y=fluxo_mensal / 1e6,
                    name='Captação líquida (R$ mi)',
                    marker_color=[COR_POSITIVO if v >= 0 else COR_NEGATIVO for v in fluxo_mensal],
                    opacity=0.85,
                )
            )
            fig.add_trace(
                go.Scatter(
                    x=fluxo.index, y=fluxo['pl'] / 1e6, name='PL (R$ mi)', yaxis='y2',
                    line={'color': '#cbd5e1', 'width': 2},
                )
            )
            fig.add_hline(y=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
            estilizar_grafico(fig, titulo='Captação líquida mensal e PL', altura=370, eixo_y='Captação líquida (R$ mi)')
            fig.update_layout(
                yaxis2={'title': 'PL (R$ mi)', 'overlaying': 'y', 'side': 'right', 'showgrid': False, 'zeroline': False}
            )
            st.plotly_chart(fig, width='stretch')
            st.caption('Os CNPJs são de fundos master: a captação reflete as aplicações e resgates dos fundos feeder.')


# ---------------------------------------------------------------------------------------------------------------------
# Aba 3: Atribuição de desempenho
# ---------------------------------------------------------------------------------------------------------------------
def render_atribuicao(fundo: str, inicio: pd.Timestamp, fim: pd.Timestamp) -> None:
    eh_prev = dados.eh_previdencia(fundo)
    df_resumo, df_detalhe = atribuicao(fundo, VERSAO_DADOS)
    meses_periodo = pd.period_range(inicio, fim, freq='M')
    df_resumo = df_resumo[df_resumo.index.isin(meses_periodo)]
    df_detalhe = df_detalhe[df_detalhe['mes'].isin(df_resumo.index)]

    if df_resumo.empty:
        st.warning('Sem meses com carteira (CDA) e cota no período selecionado.')
        return

    titulo_foco = 'atribuição de desempenho (debêntures)' if eh_prev else 'atribuição de desempenho'
    st.markdown(
        f"#### {fundo} — {titulo_foco} "
        f"({df_resumo.index.min().strftime('%m/%Y')} a {df_resumo.index.max().strftime('%m/%Y')})"
    )
    if eh_prev:
        st.caption(
            'Para cada mês, usa a carteira do fim do mês anterior: contribuição da debênture = peso no início do mês × '
            'variação do PU no CDA (`VL_MERC / QT_POS`). Títulos públicos, compromissadas e fundos RF rendem o CDI. '
            'O **resíduo** é o retorno da cota menos a soma das contribuições.'
        )
        r_prev = st.columns(5)
        r_prev[0].metric(
            'Retorno da cota (soma)',
            fmt_pct(df_resumo['Retorno da cota'].sum()),
            f"composto: {fmt_pct((1 + df_resumo['Retorno da cota']).prod() - 1)}",
            delta_color='off',
            help='Soma dos retornos mensais para fechar exatamente com as contribuições.',
            border=True,
        )
        r_prev[1].metric(
            'Debêntures',
            fmt_pct(df_resumo['Debêntures'].sum()),
            help='Soma das contribuições mensais das debêntures precificadas via PU do CDA.',
            border=True,
        )
        r_prev[2].metric(
            'Caixa e renda fixa (CDI)',
            fmt_pct(df_resumo['Caixa e renda fixa (CDI)'].sum()),
            help='Soma das contribuições mensais estimadas pelo CDI (títulos públicos, compromissadas e fundos RF).',
            border=True,
        )
        r_prev[3].metric(
            'Resíduo (return gap)',
            fmt_pct(df_resumo['Resíduo (return gap)'].sum()),
            f"{fmt_pct(df_resumo['Resíduo (return gap)'].mean(), sinal=True)} por mês",
            delta_color='off',
            help='Retorno da cota menos a soma das contribuições precificadas.',
            border=True,
        )
        r_prev[4].metric(
            'Não precificado (média)',
            fmt_pct(df_resumo['Não precificado (% PL)'].mean()),
            help='Peso médio de FIDCs, outros fundos não-RF, debêntures vendidas/vencidas no mês e demais ativos sem PU.',
            border=True,
        )

        with st.expander('O que entra no resíduo (debêntures)?'):
            st.markdown(
                '- **Cupons de juros e amortizações**: o retorno é calculado pela variação do PU (`VL_MERC_POS_FINAL / QT_POS_FINAL`) '
                'entre fechamentos mensais; nos meses em que a debênture paga juros ou amortização, o PU cai e o valor recebido em caixa entra no resíduo;\n'
                '- **Debêntures vendidas ou vencidas dentro do mês**: sem PU no fechamento do mês seguinte, passam para *Não precificado*;\n'
                '- **Posições não precificadas**: cotas de FIDCs e outros fundos de crédito não classificados como RF simples, derivativos e taxas;\n'
                '- **Operações intrames** (compras/vendas feitas após o fechamento do mês anterior).'
            )
    else:
        st.caption(
            'Para cada mês, usa a carteira do fim do mês anterior: contribuição = peso no início do mês × retorno do ativo no mês. '
            'Caixa e renda fixa rendem o CDI. O **resíduo** é o retorno da cota menos a soma das contribuições.'
        )

        # 6 KPIs fechando toda a decomposição (3x2)
        r1 = st.columns(3)
        r1[0].metric(
            'Retorno da cota (soma)',
            fmt_pct(df_resumo['Retorno da cota'].sum()),
            f"composto: {fmt_pct((1 + df_resumo['Retorno da cota']).prod() - 1)}",
            delta_color='off',
            help='Soma dos retornos mensais para fechar exatamente com as contribuições.',
            border=True,
        )
        r1[1].metric(
            'Ações compradas',
            fmt_pct(df_resumo['Ações compradas'].sum()),
            help='Soma das contribuições mensais das posições compradas em ações e ETFs.',
            border=True,
        )
        r1[2].metric(
            'Ações vendidas (short)',
            fmt_pct(df_resumo['Ações vendidas'].sum()),
            help='Soma das contribuições mensais das posições vendidas em ações.',
            border=True,
        )

        r2 = st.columns(3)
        r2[0].metric(
            'Caixa e renda fixa (CDI)',
            fmt_pct(df_resumo['Caixa e renda fixa (CDI)'].sum()),
            help='Soma das contribuições mensais estimadas pelo CDI.',
            border=True,
        )
        r2[1].metric(
            'Resíduo (return gap)',
            fmt_pct(df_resumo['Resíduo (return gap)'].sum()),
            f"{fmt_pct(df_resumo['Resíduo (return gap)'].mean(), sinal=True)} por mês",
            delta_color='off',
            help='Retorno da cota menos a soma das contribuições precificadas.',
            border=True,
        )
        r2[2].metric(
            'Não precificado (média)',
            fmt_pct(df_resumo['Não precificado (% PL)'].mean()),
            help='Peso médio de exterior, opções, futuros, cotas de fundos e ações sem preço no mês.',
            border=True,
        )

        with st.expander('O que entra no resíduo?'):
            st.markdown(
                '- **Operações feitas dentro do mês** (o cálculo supõe a carteira parada desde o fim do mês anterior);\n'
                '- **Posições não precificadas**: investimento no exterior, opções, futuros, cotas de fundos que não são ETF/renda fixa '
                'e ações que trocaram de ticker no mês;\n'
                '- **Dividendos e JCP**: o COTAHIST não é ajustado por proventos, então eles aparecem aqui (tipicamente ~0,3–0,5% ao mês '
                'para uma carteira de ações);\n'
                '- **Posições confidenciais** do CDA, taxas e custos.\n\n'
                'Um resíduo positivo e persistente, acima do que os dividendos explicam, sugere ganho com operações dentro do mês. '
                'Em fundos com muito peso não precificado (ex.: IP, com bastante exterior), o resíduo mistura principalmente o retorno dessas posições.'
            )

    # Decomposição mensal
    with st.container(border=True):
        if eh_prev:
            cores_grupos = {
                'Debêntures': CORES[fundo],
                'Caixa e renda fixa (CDI)': CORES['CDI'],
                'Resíduo (return gap)': COR_ALERTA,
            }
        else:
            cores_grupos = {
                'Ações compradas': CORES[fundo],
                'Ações vendidas': COR_NEGATIVO,
                'Caixa e renda fixa (CDI)': CORES['CDI'],
                'Resíduo (return gap)': COR_ALERTA,
            }
        x_meses = df_resumo.index.to_timestamp()
        fig = go.Figure()
        for grupo, cor in cores_grupos.items():
            fig.add_trace(go.Bar(x=x_meses, y=df_resumo[grupo], name=grupo, marker_color=cor))
        fig.add_trace(
            go.Scatter(
                x=x_meses, y=df_resumo['Retorno da cota'], name='Retorno da cota',
                mode='lines+markers', line={'color': '#f8fafc', 'width': 2.2},
            )
        )
        fig.add_hline(y=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
        estilizar_grafico(fig, titulo='Decomposição do retorno mensal', altura=420, formato_y='.1%')
        fig.update_layout(barmode='relative')
        st.plotly_chart(fig, width='stretch')

    # Maiores contribuições e Resíduo acumulado lado a lado
    grupos_ativos = ['Debêntures'] if eh_prev else ['Ações compradas', 'Ações vendidas']
    col_contrib, col_gap = st.columns([3, 2])
    with col_contrib, st.container(border=True):
        c_tit, c_n = st.columns([3, 1], vertical_alignment='center')
        c_tit.markdown(
            '#### Maiores e menores contribuições (debêntures)'
            if eh_prev else '#### Maiores e menores contribuições'
        )
        n_top = (
            c_n.segmented_control(
                'Top N', [5, 10, 15], default=10, key=f'atrib_top_{fundo}',
                label_visibility='collapsed', width='stretch',
            )
            or 10
        )

        contrib_ativo = (
            df_detalhe[df_detalhe['grupo'].isin(grupos_ativos)]
            .groupby(['ativo', 'grupo'], as_index=False)
            .agg(contribuicao=('contribuicao', 'sum'), meses=('mes', 'nunique'), peso_medio=('peso', 'mean'))
        )
        if contrib_ativo.empty:
            st.info('Sem debêntures precificadas no período.' if eh_prev else 'Sem ações precificadas no período.')
        else:
            destaques = pd.concat([
                contrib_ativo.nlargest(n_top, 'contribuicao'),
                contrib_ativo.nsmallest(n_top, 'contribuicao'),
            ]).drop_duplicates().sort_values('contribuicao')
            destaques['rotulo'] = destaques['ativo'] + destaques['grupo'].map({
                'Ações compradas': '', 'Ações vendidas': ' (short)', 'Debêntures': ''
            }).fillna('')
            fig = px.bar(
                destaques, x='contribuicao', y='rotulo', orientation='h',
                color=destaques['contribuicao'] > 0,
                color_discrete_map={True: COR_POSITIVO, False: COR_NEGATIVO},
                hover_data={'meses': True, 'peso_medio': ':.2%', 'rotulo': False},
            )
            fig.add_vline(x=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
            estilizar_grafico(
                fig,
                altura=max(420, 24 * len(destaques)),
                mostrar_legenda=False,
                hovermode='y unified',
                eixo_x='Soma das contribuições mensais',
                formato_x='.2%' if eh_prev else '.1%',
            )
            st.plotly_chart(fig, width='stretch')

    with col_gap, st.container(border=True):
        st.markdown('#### Resíduo acumulado')
        gap_acum = df_resumo['Resíduo (return gap)'].cumsum()
        fig = go.Figure(
            go.Scatter(
                x=x_meses, y=gap_acum, fill='tozeroy',
                line={'color': COR_ALERTA, 'width': 2.2}, name='Resíduo acumulado',
            )
        )
        fig.add_hline(y=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
        estilizar_grafico(fig, altura=460, mostrar_legenda=False, formato_y='.1%')
        st.plotly_chart(fig, width='stretch')
        st.caption('Soma acumulada dos resíduos mensais no período selecionado.')

    # Resumo mensal
    with st.container(border=True):
        c_tit, c_dl = st.columns([5, 1], vertical_alignment='center')
        c_tit.markdown('#### Resumo mensal')
        resumo_ord = df_resumo.sort_index(ascending=False)
        resumo_exib = resumo_ord.set_axis(resumo_ord.index.strftime('%m/%Y'))
        with c_dl:
            botao_csv(resumo_exib, f'atribuicao_mensal_{fundo.lower()}.csv', key=f'csv_atrib_{fundo}')
        lim_res = 0.01 if eh_prev else 0.03
        st.dataframe(
            resumo_exib.style.format(fmt_pct).background_gradient(
                cmap='RdYlGn', vmin=-lim_res, vmax=lim_res, subset=['Resíduo (return gap)']
            ),
            width='stretch',
        )

    # Detalhe de um mês
    with st.container(border=True):
        c_tit, c_mes, c_busca = st.columns([2, 1, 2], vertical_alignment='bottom')
        c_tit.markdown('#### Detalhe do mês')
        meses_ordenados = [p.strftime('%m/%Y') for p in sorted(df_resumo.index, reverse=True)]
        mes_str = c_mes.selectbox('Mês de referência', meses_ordenados, key=f'atrib_mes_{fundo}')
        placeholder_busca = 'Ex.: CSANC1, CMGDA2, RDORB3...' if eh_prev else 'Ex.: ITUB4, VALE3...'
        busca_atrib = c_busca.text_input('Filtrar ativo ou descrição', key=f'atrib_busca_{fundo}', placeholder=placeholder_busca)

        mes_sel = pd.Period(pd.to_datetime(mes_str, format='%m/%Y'), freq='M')
        linha = df_resumo.loc[mes_sel]
        if eh_prev:
            st.caption(
                f"Carteira base: {(mes_sel - 1).strftime('%m/%Y')}  |  "
                f"Cota: **{fmt_pct(linha['Retorno da cota'])}**  |  "
                f"Debêntures: **{fmt_pct(linha['Debêntures'])}**  |  "
                f"CDI: **{fmt_pct(linha['Caixa e renda fixa (CDI)'])}**  |  "
                f"Resíduo: **{fmt_pct(linha['Resíduo (return gap)'])}**"
            )
        else:
            st.caption(
                f"Carteira base: {(mes_sel - 1).strftime('%m/%Y')}  |  "
                f"Cota: **{fmt_pct(linha['Retorno da cota'])}**  |  "
                f"Ações: **{fmt_pct(linha['Ações compradas'] + linha['Ações vendidas'])}**  |  "
                f"CDI: **{fmt_pct(linha['Caixa e renda fixa (CDI)'])}**  |  "
                f"Resíduo: **{fmt_pct(linha['Resíduo (return gap)'])}**"
            )

        det_mes = df_detalhe[df_detalhe['mes'] == mes_sel].copy()
        ativos_mes = det_mes[det_mes['grupo'].isin(grupos_ativos)].sort_values('contribuicao')
        if not ativos_mes.empty:
            ativos_plot = ativos_mes
            sufixo_tit = ''
            if len(ativos_mes) > 30:
                ativos_plot = pd.concat([ativos_mes.head(15), ativos_mes.tail(15)]).drop_duplicates().sort_values('contribuicao')
                sufixo_tit = f' (15 maiores e 15 menores de {len(ativos_mes)})'
            ativos_plot['rotulo'] = ativos_plot['ativo'] + ativos_plot['grupo'].map({
                'Ações compradas': '', 'Ações vendidas': ' (short)', 'Debêntures': ''
            }).fillna('')
            fig = px.bar(
                ativos_plot, x='contribuicao', y='rotulo', orientation='h',
                color=ativos_plot['contribuicao'] > 0,
                color_discrete_map={True: COR_POSITIVO, False: COR_NEGATIVO},
                hover_data={'peso': ':.2%', 'retorno': ':.2%', 'rotulo': False},
            )
            fig.add_vline(x=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
            nome_ativo_tit = 'debênture' if eh_prev else 'ação'
            estilizar_grafico(
                fig,
                titulo=f"Contribuição por {nome_ativo_tit} em {mes_sel.strftime('%m/%Y')}{sufixo_tit}",
                altura=max(340, 20 * len(ativos_plot)),
                mostrar_legenda=False,
                hovermode='y unified',
                formato_x='.3%' if eh_prev else '.2%',
            )
            st.plotly_chart(fig, width='stretch')

        if busca_atrib.strip():
            termo = busca_atrib.strip().lower()
            det_mes = det_mes[
                det_mes['ativo'].fillna('').str.lower().str.contains(termo, regex=False)
                | det_mes['descricao'].fillna('').str.lower().str.contains(termo, regex=False)
            ]

        st.dataframe(
            det_mes.sort_values('contribuicao', ascending=False, na_position='last')
            [['grupo', 'classe', 'ativo', 'descricao', 'peso', 'retorno', 'contribuicao']]
            .rename(columns={
                'grupo': 'Grupo', 'classe': 'Classe', 'ativo': 'Ativo', 'descricao': 'Descrição',
                'peso': 'Peso no início', 'retorno': 'Retorno no mês', 'contribuicao': 'Contribuição',
            })
            .style.format({'Peso no início': fmt_pct, 'Retorno no mês': fmt_pct, 'Contribuição': fmt_pct}),
            width='stretch',
            hide_index=True,
        )


# ---------------------------------------------------------------------------------------------------------------------
# Aba 4: Carteira do fundo selecionado
# ---------------------------------------------------------------------------------------------------------------------
def render_carteira(fundo: str, df_carteiras: pd.DataFrame) -> None:
    eh_prev = dados.eh_previdencia(fundo)
    classe_foco = 'Debêntures' if eh_prev else 'Ações (comprado)'
    rotulo_foco = 'debêntures' if eh_prev else 'ações'

    carteira = df_carteiras[df_carteiras['fundo'] == fundo]
    pos = posicoes_fundo(fundo, VERSAO_DADOS)
    datas_cda = sorted(pos['data'].unique(), reverse=True)

    if not datas_cda:
        st.warning('Sem carteiras (CDA) disponíveis para este fundo.')
        return

    col_sel, col_info = st.columns([1, 3], vertical_alignment='bottom')
    data_cda = col_sel.selectbox(
        'Data da carteira (CDA)',
        datas_cda,
        format_func=lambda d: f'{pd.Timestamp(d):%m/%Y}',
        key=f'carteira_data_{fundo}',
    )
    pos_data = pos[pos['data'] == data_cda]
    pl = carteira.loc[carteira['data'] == data_cda, 'pl'].iloc[0]
    n_confid = int(carteira.loc[carteira['data'] == data_cda, 'confidencial'].sum())
    if n_confid:
        plural = 'posição marcada como confidencial' if n_confid == 1 else 'posições marcadas como confidenciais'
        col_info.info(f'{n_confid} {plural} no CDA de {pd.Timestamp(data_cda):%m/%Y}.')

    foco_pos = pos_data[pos_data['classe'] == classe_foco].sort_values('peso', ascending=False)
    soma_foco = foco_pos['peso'].sum()
    if len(foco_pos) and soma_foco > 0:
        pesos_norm = foco_pos['peso'] / soma_foco
        n_efetivo = f'{1 / (pesos_norm ** 2).sum():.1f}'
    else:
        n_efetivo = '-'

    cols = st.columns(5)
    cols[0].metric('PL', fmt_mi(pl), border=True)
    cols[1].metric('Debêntures (% PL)' if eh_prev else 'Ações comprado', fmt_pct(soma_foco), border=True)
    cols[2].metric(f'Nº de {rotulo_foco}', len(foco_pos), border=True)
    cols[3].metric('Top 10 (% PL)', fmt_pct(foco_pos['peso'].head(10).sum()), border=True)
    cols[4].metric(
        f'Nº efetivo de {rotulo_foco}', n_efetivo,
        help=f'1 / soma dos pesos² (HHI). Indica quantas {rotulo_foco} com peso igual teriam a mesma concentração.',
        border=True,
    )

    col_classe, col_top = st.columns([2, 3])
    with col_classe, st.container(border=True):
        por_classe = pos_data.groupby('classe')['peso'].sum().sort_values()
        fig = px.bar(
            x=por_classe.values, y=por_classe.index, orientation='h',
            color=[COR_POSITIVO if v >= 0 else COR_NEGATIVO for v in por_classe.values],
            color_discrete_map='identity',
        )
        fig.add_vline(x=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
        estilizar_grafico(
            fig, titulo='Alocação por classe (% PL)', altura=410,
            mostrar_legenda=False, hovermode='y unified', formato_x='.0%',
        )
        st.plotly_chart(fig, width='stretch')

    with col_top, st.container(border=True):
        c_tit, c_n = st.columns([3, 1], vertical_alignment='center')
        c_tit.markdown(f'#### Maiores posições em {rotulo_foco} (% PL)')
        n_top = (
            c_n.segmented_control(
                'Top posições', [10, 15, 20], default=15, key=f'carteira_top_{fundo}',
                label_visibility='collapsed', width='stretch',
            )
            or 15
        )
        top = foco_pos.head(n_top).sort_values('peso')
        if top.empty:
            st.info(f'Sem posições em {rotulo_foco} nesta data.')
        else:
            fig = px.bar(
                top, x='peso', y='ativo', orientation='h',
                color_discrete_sequence=[CORES[fundo]],
                hover_data={'descricao': True, 'peso': ':.2%'},
            )
            estilizar_grafico(
                fig, altura=370, mostrar_legenda=False, hovermode='y unified',
                formato_x='.2%' if eh_prev else '.1%',
            )
            st.plotly_chart(fig, width='stretch')

    # Tabela detalhada com busca e exportação
    with st.container(border=True):
        c_cls, c_busca, c_dl = st.columns([3, 2, 1], vertical_alignment='bottom')
        classes = sorted(pos_data['classe'].unique())
        if eh_prev:
            padrao_classes = ['Debêntures'] if 'Debêntures' in classes else classes
            placeholder_cart = 'Ex.: CSANC1, CMGDA2, LFT, KINEA...'
        else:
            padrao_classes = [c for c in classes if c.startswith('Ações')] or classes
            placeholder_cart = 'Ex.: PETR4, BDR, LFT...'
        filtro_classes = c_cls.multiselect(
            'Classes', classes, default=padrao_classes, key=f'carteira_classes_{fundo}_{pd.Timestamp(data_cda):%Y%m}'
        )
        busca = c_busca.text_input(
            'Buscar ativo ou descrição', key=f'carteira_busca_{fundo}', placeholder=placeholder_cart
        )

        tabela = pos_data[pos_data['classe'].isin(filtro_classes)].sort_values('peso', ascending=False)
        if busca.strip():
            termo = busca.strip().lower()
            tabela = tabela[
                tabela['ativo'].fillna('').str.lower().str.contains(termo, regex=False)
                | tabela['descricao'].fillna('').str.lower().str.contains(termo, regex=False)
            ]

        tabela_exib = tabela[['classe', 'ativo', 'descricao', 'valor', 'peso', 'valor_compras', 'valor_vendas']].rename(
            columns={
                'classe': 'Classe', 'ativo': 'Ativo', 'descricao': 'Descrição', 'valor': 'Valor',
                'peso': '% PL', 'valor_compras': 'Compras no mês', 'valor_vendas': 'Vendas no mês',
            }
        )
        with c_dl:
            botao_csv(
                tabela_exib,
                f'carteira_{fundo.lower()}_{pd.Timestamp(data_cda):%Y%m}.csv',
                key=f'csv_cart_{fundo}_{pd.Timestamp(data_cda):%Y%m}',
            )
        st.dataframe(
            tabela_exib.style.format({
                'Valor': fmt_mi, '% PL': fmt_pct, 'Compras no mês': fmt_mi, 'Vendas no mês': fmt_mi
            }),
            width='stretch',
            hide_index=True,
        )

    # Histórico da alocação por classe
    with st.container(border=True):
        hist_classe = pos.groupby(['data', 'classe'])['peso'].sum().reset_index()
        fig = px.bar(hist_classe, x='data', y='peso', color='classe')
        estilizar_grafico(
            fig, titulo='Histórico da alocação por classe (% PL)', altura=420,
            formato_y='.0%', legenda_topo=False,
        )
        fig.update_layout(barmode='relative', legend={'orientation': 'h', 'y': -0.18, 'title_text': None})
        st.plotly_chart(fig, width='stretch')

    # Evolução histórica específica por tipo de fundo (3 gráficos compactos lado a lado)
    todas_datas = sorted(pos['data'].unique())
    c1, c2, c3 = st.columns(3)

    if eh_prev:
        with c1, st.container(border=True):
            hist_n_deb = (
                pos[pos['classe'] == 'Debêntures'].groupby('data')['ativo'].nunique()
                .reindex(todas_datas, fill_value=0)
            )
            fig = px.line(x=hist_n_deb.index, y=hist_n_deb.values, markers=True)
            fig.update_traces(line_color=CORES[fundo], line_width=2.2)
            estilizar_grafico(fig, titulo='Debêntures em carteira (nº)', altura=270, mostrar_legenda=False)
            st.plotly_chart(fig, width='stretch')

        with c2, st.container(border=True):
            hist_peso_deb = (
                pos[pos['classe'] == 'Debêntures'].groupby('data')['peso'].sum()
                .reindex(todas_datas, fill_value=0)
            )
            fig = px.line(x=hist_peso_deb.index, y=hist_peso_deb.values, markers=True)
            fig.update_traces(line_color=COR_POSITIVO, line_width=2.2)
            estilizar_grafico(fig, titulo='Alocação em debêntures (% PL)', altura=270, mostrar_legenda=False, formato_y='.0%')
            st.plotly_chart(fig, width='stretch')

        with c3, st.container(border=True):
            hist_cotas_f = (
                pos[pos['classe'] == 'Cotas de fundos'].groupby('data')['peso'].sum()
                .reindex(todas_datas, fill_value=0)
            )
            fig = px.line(x=hist_cotas_f.index, y=hist_cotas_f.values, markers=True)
            fig.update_traces(line_color=COR_ALERTA, line_width=2.2)
            estilizar_grafico(fig, titulo='Cotas de fundos (% PL)', altura=270, mostrar_legenda=False, formato_y='.0%')
            st.plotly_chart(fig, width='stretch')
    else:
        with c1, st.container(border=True):
            hist_acoes = (
                pos[pos['classe'] == 'Ações (comprado)'].groupby('data')['ativo'].nunique()
                .reindex(todas_datas, fill_value=0)
            )
            fig = px.line(x=hist_acoes.index, y=hist_acoes.values, markers=True)
            fig.update_traces(line_color=CORES[fundo], line_width=2.2)
            estilizar_grafico(fig, titulo='Ações compradas (nº)', altura=270, mostrar_legenda=False)
            st.plotly_chart(fig, width='stretch')

        with c2, st.container(border=True):
            hist_vendidas = (
                pos[pos['classe'] == 'Ações (vendido)'].groupby('data')['ativo'].nunique()
                .reindex(todas_datas, fill_value=0)
            )
            if hist_vendidas.sum() == 0:
                st.markdown('**Ações vendidas (short)**')
                st.info('Sem ações vendidas (short) no histórico do CDA.')
            else:
                fig = px.line(x=hist_vendidas.index, y=hist_vendidas.values, markers=True)
                fig.update_traces(line_color=COR_NEGATIVO, line_width=2.2)
                estilizar_grafico(fig, titulo='Ações vendidas / short (nº)', altura=270, mostrar_legenda=False)
                st.plotly_chart(fig, width='stretch')
                st.caption('Obrigações por ações e outros TVM recebidos em empréstimo.')

        with c3, st.container(border=True):
            acoes_exterior = carteira[carteira['acao_exterior']]
            hist_exterior = (
                dados.nome_acao_exterior(acoes_exterior).groupby(acoes_exterior['data']).nunique()
                .reindex(todas_datas, fill_value=0)
            )
            if hist_exterior.sum() == 0:
                st.markdown('**Ações no exterior**')
                st.info('Sem ações diretas no exterior no histórico do CDA.')
            else:
                fig = px.line(x=hist_exterior.index, y=hist_exterior.values, markers=True)
                fig.update_traces(line_color=CORES['IP'], line_width=2.2)
                estilizar_grafico(fig, titulo='Ações no exterior (nº)', altura=270, mostrar_legenda=False)
                st.plotly_chart(fig, width='stretch')
                st.caption('Exclui fundos offshore, caixa, títulos, opções e swaps.')


# ---------------------------------------------------------------------------------------------------------------------
# Aba 5: Movimentações entre carteiras
# ---------------------------------------------------------------------------------------------------------------------
def render_movimentacoes(fundo: str, df_carteiras: pd.DataFrame) -> None:
    eh_prev = dados.eh_previdencia(fundo)
    carteira = df_carteiras[df_carteiras['fundo'] == fundo]
    pos = posicoes_fundo(fundo, VERSAO_DADOS)
    datas_cda = sorted(pos['data'].unique(), reverse=True)

    if len(datas_cda) < 2:
        st.info('O fundo tem só uma carteira no CDA; não há com o que comparar.')
        return

    with st.container(border=True):
        col_a, col_b, col_c = st.columns([1, 1, 2])
        data_atual = col_a.selectbox(
            'Carteira', datas_cda[:-1], format_func=lambda d: f'{pd.Timestamp(d):%m/%Y}',
            key=f'mov_atual_{fundo}',
        )
        anteriores = [d for d in datas_cda if d < data_atual]
        data_anterior = col_b.selectbox(
            'Comparar com', anteriores, format_func=lambda d: f'{pd.Timestamp(d):%m/%Y}',
            key=f'mov_ant_{fundo}_{pd.Timestamp(data_atual):%Y%m}',
        )
        opcoes_classes = sorted(pos['classe'].unique())
        if eh_prev:
            padrao_mov = ['Debêntures'] if 'Debêntures' in opcoes_classes else opcoes_classes
        else:
            padrao_mov = [c for c in opcoes_classes if c.startswith('Ações')] or opcoes_classes
        classes_mov = col_c.multiselect(
            'Classes', opcoes_classes, default=padrao_mov, key=f'mov_classes_{fundo}'
        )

    # Carteira que não soma ~100% do PL tem posições omitidas
    totais = dados.peso_total(carteira)
    for data_ref in [data_anterior, data_atual]:
        total = totais.get(data_ref)
        if total is not None and abs(total - 1) > 0.02:
            st.warning(
                f'A carteira de {pd.Timestamp(data_ref):%m/%Y} soma {total:.1%} do PL. '
                'Parte das posições pode estar omitida (ex.: confidencial), então algumas Entradas/Saídas '
                'podem não representar compras ou vendas efetivas.'
            )

    limiar_var = 0.0005 if eh_prev else 0.0025
    df_mov = dados.movimentacoes(pos, data_atual, data_anterior, limiar_variacao=limiar_var)
    df_mov = df_mov[df_mov['classe'].isin(classes_mov)]

    # Cards de resumo por tipo de movimento
    rotulos = [
        ('Entrada', 'Entradas', COR_POSITIVO),
        ('Saída', 'Saídas', COR_NEGATIVO),
        ('Aumento', 'Aumentos', '#8ac926'),
        ('Redução', 'Reduções', COR_ALERTA),
    ]
    if not eh_prev:
        rotulos.append(('Troca de código', 'Trocas de código', '#94a3b8'))

    cols = st.columns(len(rotulos))
    limite_lista = 10
    for col_ui, (mov, rotulo, cor) in zip(cols, rotulos):
        sel = df_mov[df_mov['movimento'] == mov]
        nomes = (sel['ativo'] + sel['observacao'].map(lambda o: f' ({o})' if o else '')).tolist()
        if not nomes:
            lista_txt = 'Nenhum ativo'
        elif len(nomes) > limite_lista:
            lista_txt = ', '.join(nomes[:limite_lista]) + f' <em>(+{len(nomes) - limite_lista} na tabela)</em>'
        else:
            lista_txt = ', '.join(nomes)
        with col_ui, st.container(border=True):
            st.markdown(
                f"<div style='border-left:3px solid {cor};padding-left:0.55rem;'>"
                f"<div style='font-size:0.82rem;color:#94a3b8;'>{rotulo}</div>"
                f"<div style='font-size:1.55rem;font-weight:700;font-variant-numeric:tabular-nums;'>{len(sel)}</div>"
                f"</div>"
                f"<div class='mov-lista'>{lista_txt}</div>",
                unsafe_allow_html=True,
            )

    if eh_prev:
        st.caption(
            'Uma Saída em debêntures pode ser venda, vencimento ou resgate antecipado (ou posição confidencial). '
            'Saídas que voltam nas 3 carteiras seguintes são indicadas.'
        )
    else:
        st.caption(
            'Uma Saída pode ser posição que ficou confidencial ou mudou de código, não necessariamente uma venda. '
            'Trocas de código (ex.: ELET3 → AXIA3, RENT1 → RENT9) são separadas; Saídas que voltam nas 3 carteiras seguintes são indicadas.'
        )

    # Gráfico de variação de peso
    relevantes = df_mov[df_mov['movimento'] != 'Sem mudança relevante'].sort_values('variacao_peso').copy()
    if not relevantes.empty:
        with st.container(border=True):
            rel_plot = relevantes
            sufixo_mov = ''
            if len(relevantes) > 40:
                rel_plot = pd.concat([relevantes.head(20), relevantes.tail(20)]).drop_duplicates().sort_values('variacao_peso')
                sufixo_mov = f' (20 maiores altas e 20 maiores quedas de {len(relevantes)})'
            rel_plot['rotulo'] = rel_plot['ativo'] + np.where(
                rel_plot['classe'] == 'Ações (vendido)', ' (short)', ''
            )
            fig = px.bar(
                rel_plot, x='variacao_peso', y='rotulo', orientation='h', color='movimento',
                color_discrete_map={
                    'Entrada': COR_POSITIVO, 'Aumento': '#8ac926', 'Redução': COR_ALERTA,
                    'Saída': COR_NEGATIVO, 'Troca de código': '#94a3b8',
                },
                hover_data={'peso_anterior': ':.2%', 'peso_atual': ':.2%', 'rotulo': False},
            )
            fig.add_vline(x=0, line_dash='dot', line_color=COR_LINHA_REF, line_width=1)
            estilizar_grafico(
                fig,
                titulo=f'Variação de peso (p.p. do PL){sufixo_mov}',
                altura=max(320, 22 * len(rel_plot)),
                hovermode='y unified',
                formato_x='.2%' if eh_prev else '.1%',
            )
            st.plotly_chart(fig, width='stretch')
            lim_pp = '0,05 p.p.' if eh_prev else '0,25 p.p.'
            st.caption(
                f'Aumento/Redução: variação de peso maior que {lim_pp}. '
                'Parte da variação vem da oscilação de preço/PU ou da variação do PL, não só de compras e vendas.'
            )

    # Tabela completa de movimentações
    with st.container(border=True):
        c_filtro, c_busca_m, c_dl = st.columns([3, 2, 1], vertical_alignment='bottom')
        tipos_disponiveis = sorted(df_mov['movimento'].unique())
        padrao_tipos = [t for t in tipos_disponiveis if t != 'Sem mudança relevante'] or tipos_disponiveis
        filtro_mov = c_filtro.multiselect(
            'Filtrar movimentos', tipos_disponiveis, default=padrao_tipos,
            key=f'mov_filtro_{fundo}_{pd.Timestamp(data_atual):%Y%m}_{pd.Timestamp(data_anterior):%Y%m}',
        )
        busca_mov = c_busca_m.text_input(
            'Buscar ativo',
            key=f'mov_busca_{fundo}',
            placeholder='Ex.: CSANC1, RDORB3...' if eh_prev else 'Ex.: ITUB4, VALE3...',
        )
        df_mov_filt = df_mov[df_mov['movimento'].isin(filtro_mov)]
        if busca_mov.strip():
            termo = busca_mov.strip().lower()
            df_mov_filt = df_mov_filt[df_mov_filt['ativo'].fillna('').str.lower().str.contains(termo, regex=False)]

        df_mov_exib = (
            df_mov_filt
            [['movimento', 'classe', 'ativo', 'peso_anterior', 'peso_atual', 'variacao_peso',
              'compras_no_mes', 'vendas_no_mes', 'observacao']]
            .rename(columns={
                'movimento': 'Movimento', 'classe': 'Classe', 'ativo': 'Ativo',
                'peso_anterior': 'Peso anterior', 'peso_atual': 'Peso atual', 'variacao_peso': 'Variação',
                'compras_no_mes': 'Compras no mês', 'vendas_no_mes': 'Vendas no mês', 'observacao': 'Observação',
            })
        )
        with c_dl:
            botao_csv(
                df_mov_exib,
                f'movimentacoes_{fundo.lower()}_{pd.Timestamp(data_atual):%Y%m}.csv',
                key=f'csv_mov_{fundo}_{pd.Timestamp(data_atual):%Y%m}',
            )
        st.dataframe(
            df_mov_exib.style.format({
                'Peso anterior': fmt_pct,
                'Peso atual': fmt_pct,
                'Variação': lambda x: fmt_pct(x, sinal=True),
                'Compras no mês': fmt_mi,
                'Vendas no mês': fmt_mi,
            }),
            width='stretch',
            hide_index=True,
        )

    # Histórico de peso por ativo
    with st.container(border=True):
        st.markdown(
            '#### Histórico de peso por debênture'
            if (eh_prev and classes_mov == ['Debêntures'])
            else '#### Histórico de peso por ativo'
        )
        acoes_hist = pos[pos['classe'].isin(classes_mov)]
        if acoes_hist.empty:
            st.info('Selecione ao menos uma classe com posições para visualizar o histórico.')
        else:
            ultimos = acoes_hist[acoes_hist['data'] == acoes_hist['data'].max()].nlargest(5, 'peso')['ativo'].tolist()
            selecionados = st.multiselect(
                'Ativos',
                sorted(acoes_hist['ativo'].unique()),
                default=ultimos,
                key=f'mov_hist_ativos_{fundo}',
            )
            if selecionados:
                hist = (
                    acoes_hist[acoes_hist['ativo'].isin(selecionados)]
                    .pivot_table(index='data', columns='ativo', values='peso', aggfunc='sum')
                    .reindex(sorted(pos['data'].unique()))
                    .fillna(0)
                )
                fig = px.line(hist, markers=True)
                estilizar_grafico(fig, altura=400, eixo_y='% PL', formato_y='.2%' if eh_prev else '.1%')
                st.plotly_chart(fig, width='stretch')


# ---------------------------------------------------------------------------------------------------------------------
# Execução principal
# ---------------------------------------------------------------------------------------------------------------------
def main() -> None:
    injetar_css()

    df_cotas = cotas(VERSAO_DADOS)
    df_bench = benchmarks(VERSAO_DADOS)
    df_carteiras = carteiras(VERSAO_DADOS)

    benchmark_grupo, fundo, inicio, fim = render_sidebar(df_cotas, df_carteiras)
    render_cabecalho(benchmark_grupo, fundo, inicio, fim)

    # on_change='rerun' habilita execução sob demanda: só a aba aberta executa e renderiza
    aba_geral, aba_rent, aba_atrib, aba_carteira, aba_mov = st.tabs(
        ['Visão geral', 'Rentabilidade', 'Atribuição', 'Carteira', 'Movimentações'],
        key='aba_ativa',
        on_change='rerun',
    )

    if aba_geral.open:
        with aba_geral:
            render_visao_geral(benchmark_grupo, df_cotas, df_bench, df_carteiras, inicio, fim)

    if aba_rent.open:
        with aba_rent:
            render_rentabilidade(fundo, df_cotas, df_bench, inicio, fim)

    if aba_atrib.open:
        with aba_atrib:
            render_atribuicao(fundo, inicio, fim)

    if aba_carteira.open:
        with aba_carteira:
            render_carteira(fundo, df_carteiras)

    if aba_mov.open:
        with aba_mov:
            render_movimentacoes(fundo, df_carteiras)


if __name__ == '__main__':
    main()

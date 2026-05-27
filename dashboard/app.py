import streamlit as st
import pandas as pd


# =========================================
# Configuração da página
# =========================================

st.set_page_config(
    page_title="SaaS Big Data Platform",
    layout="wide"
)

st.title(
    "📊 SaaS Big Data Platform Dashboard"
)


# =========================================
# Carregar dados
# =========================================

revenue = pd.read_csv(
    "dashboard/data/revenue.csv"
)

mrr_arr = pd.read_csv(
    "dashboard/data/mrr_arr.csv"
)

churn = pd.read_csv(
    "dashboard/data/churn.csv"
)

mau = pd.read_csv(
    "dashboard/data/mau.csv"
)

customers = pd.read_csv(
    "dashboard/data/top_customers.csv"
)


# =========================================
# KPIs
# =========================================

mrr = mrr_arr["mrr"].iloc[0]

arr = mrr_arr["arr"].iloc[0]

churn_rate = churn["churn_rate"].iloc[0]

receita_total = revenue["total_revenue"].iloc[0]

ticket_medio = revenue["avg_ticket"].iloc[0]

transacoes = revenue["total_transactions"].iloc[0]

mau_total = mau["mau"].max()


# Aproximação temporária
arpu = receita_total / customers.shape[0]


# =========================================
# Linha 1 KPIs
# =========================================

col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(
        "MRR (Receita Recorrente Mensal)",
        f"R$ {mrr:,.0f}"
    )

with col2:
    st.metric(
        "ARR (Receita Recorrente Anual)",
        f"R$ {arr:,.0f}"
    )

with col3:
    st.metric(
        "ARPU (Receita Média por Usuário)",
        f"R$ {arpu:,.0f}"
    )

with col4:
    st.metric(
        "Churn Rate",
        f"{churn_rate:.2f}%"
    )


# =========================================
# Linha 2 KPIs
# =========================================

col5, col6, col7, col8 = st.columns(4)

with col5:
    st.metric(
        "MAU (Usuários Ativos Mensais)",
        f"{mau_total:,}"
    )

with col6:
    st.metric(
        "Ticket Médio",
        f"R$ {ticket_medio:,.0f}"
    )

with col7:
    st.metric(
        "Receita Total",
        f"R$ {receita_total:,.0f}"
    )

with col8:
    st.metric(
        "Total de Transações",
        f"{transacoes:,}"
    )


# =========================================
# Top Clientes
# =========================================

st.subheader(
    "🏆 Top Clientes por MRR"
)

top_customers = customers.sort_values(
    by="customer_mrr",
    ascending=False
)

st.bar_chart(
    top_customers.set_index(
        "customer_id"
    )["customer_mrr"]
)


# =========================================
# MAU
# =========================================

st.subheader(
    "📈 MAU (Usuários Ativos Mensais)"
)

st.line_chart(
    mau.set_index(
        "month"
    )["mau"]
)


# =========================================
# Resumo Financeiro
# =========================================

st.subheader(
    "💰 Resumo Financeiro"
)

financial_summary = pd.DataFrame({

    "Métrica":[
        "Receita Total",
        "Ticket Médio",
        "Total de Transações",
        "MRR",
        "ARR",
        "ARPU",
        "Churn Rate"
    ],

    "Valor":[
        receita_total,
        ticket_medio,
        transacoes,
        mrr,
        arr,
        arpu,
        churn_rate
    ]

})

st.dataframe(
    financial_summary,
    use_container_width=True
)
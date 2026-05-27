"""
SaaS B2B Synthetic Data Generator
==================================
Gera 5 datasets sintéticos com anomalias realistas de producao.
Volume total: ~2,78 milhoes de registros | ~357 MB em CSV

Otimizado para maquinas com 4GB de RAM:
- Geracao em chunks para controlar uso de memoria
- Seed fixo para reprodutibilidade
- Relatorio de validacao ao final

Datasets gerados:
  customers.csv      --  50.000 linhas  (CSV — exportacao do CRM)
  subscriptions.csv  --  80.000 linhas  (CSV — dump do sistema de billing)
  acquisition.csv    --  50.000 linhas  (CSV — exportacao da plataforma de marketing)
  payments.jsonl     -- 600.000 linhas  (JSON Lines — webhooks do gateway de pagamento)
  events.jsonl       -- 2.000.000 linhas (JSON Lines — logs de comportamento do produto)

Formato JSON Lines (JSONL): um objeto JSON por linha.
  - Formato nativo de APIs, webhooks e sistemas de event tracking
  - Leitura eficiente em chunks sem carregar tudo na memoria
  - PySpark le JSONL nativo com spark.read.json()
"""

import random
import uuid
import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from faker import Faker

# Reproducibilidade
random.seed(42)
np.random.seed(42)
fake = Faker("pt_BR")
Faker.seed(42)

OUTPUT_DIR = "saas_data"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Constantes de dominio
SEGMENTS       = ["SMB"] * 60 + ["Mid-Market"] * 30 + ["Enterprise"] * 10
INDUSTRIES     = (["Fintech"] * 25 + ["SaaS"] * 20 + ["E-commerce"] * 15 +
                  ["Healthtech"] * 15 + ["Edtech"] * 10 +
                  ["Logistica"] * 8  + ["Varejo"] * 7)
STATES_BR      = ["SP","RJ","MG","RS","PR","SC","BA","CE","PE","GO","DF","ES","MT","MS","PA"]
COUNTRIES      = (["Brasil"] * 70 + ["Portugal"] * 10 + ["Argentina"] * 6 +
                  ["Chile"] * 5 + ["Mexico"] * 4 + ["Colombia"] * 3 + ["Peru"] * 2)
SALES_REPS     = [str(uuid.uuid4())[:8] for _ in range(12)]
PLAN_NAMES     = ["Starter", "Growth", "Professional", "Enterprise"]
PLAN_MRR       = {
    "Starter":      (297,  497),
    "Growth":       (797,  1297),
    "Professional": (1997, 3497),
    "Enterprise":   (4997, 14997),
}
PLAN_VARIANTS  = {
    "Starter":      ["Starter", "starter", "STARTER"],
    "Growth":       ["Growth",  "growth",  "GROWTH"],
    "Professional": ["Professional", "professional", "PROFESSIONAL"],
    "Enterprise":   ["Enterprise",   "enterprise",   "ENTERPRISE"],
}
CHANNELS       = ["organic","paid_search","social","referral","outbound","event","partner"]
EVENT_TYPES    = ["login","feature_used","export","api_call",
                  "support_ticket","upgrade_viewed","report_generated"]
FEATURES       = ["dashboard","relatorios","api","integracoes",
                  "usuarios","faturamento","suporte"]
CANCEL_REASONS = ["price","competitor","feature_gap","bankruptcy","no_use","support"]
PAY_METHODS    = ["credit_card","boleto","pix","wire_transfer"]
GW_SUCCESS     = "00"
GW_ERRORS      = ["51","54","61","14","57","96"]
STATUS_DIST    = ["active"]*55 + ["churned"]*25 + ["paused"]*10 + ["trial"]*10
STATUS_PAY     = ["paid"]*82 + ["failed"]*10 + ["refunded"]*5 + ["pending"]*3
# Concentracao de pagamentos em dias especificos (realista para SaaS)
PAY_DAYS       = [1]*25 + [5]*20 + [10]*20 + [15]*15 + list(range(2, 29))
MONTH_WEIGHTS  = [2,1,1,1,1,2,1,1,1,1,1,1]
MONTH_PROBS    = np.array(MONTH_WEIGHTS) / sum(MONTH_WEIGHTS)

START_DATE = datetime(2021, 1, 1)
END_DATE   = datetime(2024, 6, 30)

def uid():
    return str(uuid.uuid4())

def rand_ts(start=START_DATE, end=END_DATE):
    delta = int((end - start).total_seconds())
    return start + timedelta(seconds=random.randint(0, delta))


# =============================================================================
# 1. CUSTOMERS  (50.000 linhas)
# =============================================================================
print("\n[1/5] Gerando customers.csv ...")

N_CUSTOMERS  = 50_000
rep_weights  = [0.20, 0.17, 0.13] + [0.50 / 9] * 9
rep_choices  = np.random.choice(SALES_REPS, size=N_CUSTOMERS, p=rep_weights)

customers = []
for i in range(N_CUSTOMERS):
    cid     = uid()
    country = random.choice(COUNTRIES)
    state   = random.choice(STATES_BR) if country == "Brasil" else None

    # Anomalia: 3% country Brasil mas state nulo
    if country == "Brasil" and random.random() < 0.03:
        state = None

    # Picos em Jan/Jul (inicio de trimestre)
    month = np.random.choice(range(1, 13), p=MONTH_PROBS)
    year  = random.randint(2021, 2024)
    try:
        created = datetime(year, int(month), random.randint(1, 28))
    except ValueError:
        created = datetime(year, int(month), 1)

    # Anomalia: 2% created_at nulo
    created_at = None if random.random() < 0.02 else created

    # Anomalia: 0.5% created_at no futuro (erro de sistema)
    if random.random() < 0.005:
        created_at = datetime(2025, random.randint(1, 12), random.randint(1, 28))

    # Anomalia: 5% company_name com casing inconsistente
    name = fake.company()
    if random.random() < 0.05:
        name = random.choice([name.upper(), name.lower(), name.title()])

    customers.append({
        "customer_id":          cid,
        "company_name":         name,
        "segment":              random.choice(SEGMENTS),
        "industry":             random.choice(INDUSTRIES),
        "country":              country,
        "state":                state,
        "created_at":           created_at,
        "sales_rep_id":         rep_choices[i],
        "onboarding_completed": random.random() > 0.15,
    })

df_customers = pd.DataFrame(customers)

# Anomalia: 1% customer_id duplicado (bug de ETL legado)
dup_idx      = df_customers.sample(frac=0.01, random_state=42).index
df_customers = pd.concat([df_customers, df_customers.loc[dup_idx]],
                         ignore_index=True)

# 800 IDs LGPD: aparecem em events mas nao em customers (clientes deletados)
lgpd_ids = [uid() for _ in range(800)]

df_customers.to_csv(f"{OUTPUT_DIR}/customers.csv", index=False, encoding="utf-8")
valid_customer_ids = df_customers["customer_id"].tolist()
print(f"    OK — {len(df_customers):,} linhas")


# =============================================================================
# 2. ACQUISITION  (50.000 linhas)
# =============================================================================
print("[2/5] Gerando acquisition.csv ...")

unique_cids = df_customers["customer_id"].unique()[:N_CUSTOMERS]
acquisition = []

# Mapa de created_at para calcular acquisition_date coerente
created_map = dict(zip(df_customers["customer_id"], df_customers["created_at"]))

for cid in unique_cids:
    channel = random.choice(CHANNELS)

    # Anomalia: 8% channel nulo (sem UTM)
    if random.random() < 0.08:
        channel = None

    acq_cost = 0.0
    if channel in ("paid_search", "social", "event"):
        acq_cost = round(random.uniform(200, 2500), 2)
    elif channel in ("outbound", "partner"):
        acq_cost = round(random.uniform(500, 5000), 2)
    elif channel == "referral":
        acq_cost = round(random.uniform(50, 300), 2)

    # Anomalia: 3% custo zero em canal pago
    if channel in ("paid_search", "social") and random.random() < 0.03:
        acq_cost = 0.0

    # Anomalia: 0.2% custo negativo (erro de integracao)
    if random.random() < 0.002:
        acq_cost = -abs(acq_cost)

    raw_created = created_map.get(cid)
    if pd.isna(raw_created) or raw_created is None:
        raw_created = rand_ts()
    if isinstance(raw_created, str):
        raw_created = datetime.fromisoformat(raw_created)

    acq_date = raw_created - timedelta(days=random.randint(1, 30))

    # Anomalia: 1% acq_date posterior ao created_at (delay CRM -> DW)
    if random.random() < 0.01:
        acq_date = raw_created + timedelta(days=random.randint(1, 10))

    first_touch = random.choice(CHANNELS)
    last_touch  = first_touch
    # 40% multi-touch real
    if random.random() < 0.40:
        last_touch = random.choice(CHANNELS)

    campaign_id = None
    if channel and channel != "organic":
        campaign_id = f"CMP-{random.randint(1000, 9999)}"
        # Anomalia: 2% campaign_id de campanha deletada
        if random.random() < 0.02:
            campaign_id = f"CMP-DELETED-{random.randint(10000, 99999)}"

    acquisition.append({
        "customer_id":      cid,
        "channel":          channel,
        "campaign_id":      campaign_id,
        "acquisition_cost": acq_cost,
        "acquisition_date": acq_date,
        "sales_cycle_days": max(1, int(np.random.lognormal(2.5, 1.0))),
        "lead_source":      random.choice(["inbound","outbound","referral","partner"]),
        "first_touch":      first_touch,
        "last_touch":       last_touch,
    })

df_acq = pd.DataFrame(acquisition)
df_acq.to_csv(f"{OUTPUT_DIR}/acquisition.csv", index=False, encoding="utf-8")
print(f"    OK — {len(df_acq):,} linhas")


# =============================================================================
# 3. SUBSCRIPTIONS  (80.000 linhas)
# =============================================================================
print("[3/5] Gerando subscriptions.csv ...")

N_SUBS      = 80_000
sub_map     = {}   # customer_id -> (subscription_id, plan, mrr, start_date)
subscriptions = []

for _ in range(N_SUBS):
    sid    = uid()
    status = random.choice(STATUS_DIST)
    plan   = random.choice(PLAN_NAMES)
    mrr    = round(random.uniform(*PLAN_MRR[plan]), 2)

    # Anomalia: plan_name com encoding misto em 8%
    plan_name = plan
    if random.random() < 0.08:
        plan_name = random.choice(PLAN_VARIANTS[plan])

    plan_type  = "annual" if random.random() < 0.60 else "monthly"
    start_date = rand_ts()
    end_date   = None

    if status in ("churned", "paused"):
        end_date = start_date + timedelta(days=random.randint(30, 730))

    # Anomalia: 1.2% start_date posterior ao end_date (inversao de datas)
    if end_date and random.random() < 0.012:
        start_date, end_date = end_date, start_date

    # Anomalia: 4% active mas end_date no passado (churn silencioso)
    if status == "active" and random.random() < 0.04:
        end_date = datetime(2023, random.randint(1, 12), random.randint(1, 28))

    cancel_reason = None
    if status == "churned":
        # Anomalia: 6% churned sem motivo de cancelamento
        if random.random() > 0.06:
            cancel_reason = random.choice(CANCEL_REASONS)

    # Anomalia: 0.5% mrr negativo (estorno mal registrado)
    if random.random() < 0.005:
        mrr = -abs(mrr)

    upgraded_from = None
    if random.random() < 0.30 and plan != "Starter":
        upgraded_from = PLAN_NAMES[PLAN_NAMES.index(plan) - 1]

    # Anomalia: 1% customer_id orfao (ref a cliente LGPD deletado)
    cid = random.choice(lgpd_ids) if random.random() < 0.01 \
          else random.choice(valid_customer_ids)

    subscriptions.append({
        "subscription_id":     sid,
        "customer_id":         cid,
        "plan_name":           plan_name,
        "plan_type":           plan_type,
        "mrr":                 mrr,
        "start_date":          start_date,
        "end_date":            end_date,
        "status":              status,
        "cancellation_reason": cancel_reason,
        "upgraded_from":       upgraded_from,
    })

    if cid not in sub_map:
        sub_map[cid] = []
    sub_map[cid].append((sid, plan, abs(mrr), start_date))

df_subs = pd.DataFrame(subscriptions)
df_subs.to_csv(f"{OUTPUT_DIR}/subscriptions.csv", index=False, encoding="utf-8")

# Mapas usados na geracao de payments
sub_ids       = df_subs["subscription_id"].tolist()
sub_cid_map   = dict(zip(df_subs["subscription_id"], df_subs["customer_id"]))
sub_mrr_map   = dict(zip(df_subs["subscription_id"], df_subs["mrr"]))
sub_start_map = dict(zip(df_subs["subscription_id"], df_subs["start_date"]))
cust_seg_map  = dict(zip(df_customers["customer_id"], df_customers.get("segment", ["SMB"]*len(df_customers))))
cust_cty_map  = dict(zip(df_customers["customer_id"], df_customers["country"]))

print(f"    OK — {len(df_subs):,} linhas")


# =============================================================================
# 4. PAYMENTS  (600.000 linhas — chunks de 100k para poupar RAM)
# =============================================================================
print("[4/5] Gerando payments.jsonl ...")
# JSON Lines (JSONL): um objeto JSON por linha
# Simula webhooks do gateway de pagamento (Stripe/Adyen)
# PySpark le com: spark.read.json("/Volumes/.../payments.jsonl")

N_PAYMENTS = 600_000
CHUNK_SIZE = 100_000
first_chunk    = True
total_payments = 0

for chunk_num, chunk_start in enumerate(range(0, N_PAYMENTS, CHUNK_SIZE), 1):
    chunk_n = min(CHUNK_SIZE, N_PAYMENTS - chunk_start)
    chunk   = []

    for _ in range(chunk_n):
        sid      = random.choice(sub_ids)
        cid      = sub_cid_map[sid]
        mrr      = abs(sub_mrr_map.get(sid, 500))
        status   = random.choice(STATUS_PAY)
        amount   = round(mrr * random.uniform(0.97, 1.03), 2)

        # Anomalia: 0.1% amount muito alto (multa/cobranca manual)
        if random.random() < 0.001:
            amount = round(mrr * random.uniform(50, 60), 2)

        # Anomalia: 0.2% paid com amount zero (isencao)
        if status == "paid" and random.random() < 0.002:
            amount = 0.0

        # Data concentrada em dias especificos do mes
        pay_day = random.choice(PAY_DAYS)
        pay_yr  = random.randint(2021, 2024)
        pay_mo  = random.randint(1, 12)
        try:
            pay_date = datetime(pay_yr, pay_mo, min(pay_day, 28))
        except ValueError:
            pay_date = datetime(pay_yr, pay_mo, 1)
        pay_date += timedelta(hours=random.randint(0, 23))
        due_date  = pay_date - timedelta(days=random.randint(0, 5))

        # Anomalia: 0.8% payment_date anterior ao start_date da assinatura
        sub_start = sub_start_map.get(sid)
        if sub_start and random.random() < 0.008:
            if isinstance(sub_start, str):
                sub_start = datetime.fromisoformat(sub_start)
            try:
                pay_date = sub_start - timedelta(days=random.randint(1, 30))
            except Exception:
                pass

        country  = cust_cty_map.get(cid, "Brasil")
        currency = "BRL" if country == "Brasil" else random.choice(["USD", "BRL"])

        # Anomalia: 1.5% moeda inconsistente (Brasil com USD)
        if country == "Brasil" and random.random() < 0.015:
            currency = "USD"

        segment = cust_seg_map.get(cid, "SMB")
        if segment == "Enterprise":
            pay_method = random.choice(
                ["wire_transfer"]*40 + ["credit_card"]*30 + ["boleto"]*20 + ["pix"]*10)
        else:
            pay_method = random.choice(
                ["pix"]*35 + ["credit_card"]*35 + ["boleto"]*25 + ["wire_transfer"]*5)

        gw_code = GW_SUCCESS if status == "paid" else random.choice(GW_ERRORS)

        # Anomalia: 2% gateway_transaction_id nulo em falhas
        gtid = uid()
        if status == "failed" and random.random() < 0.02:
            gtid = None

        chunk.append({
            "payment_id":             uid(),
            "subscription_id":        sid,
            "customer_id":            cid,
            "amount":                 amount,
            "currency":               currency,
            "payment_date":           pay_date,
            "due_date":               due_date,
            "status":                 status,
            "payment_method":         pay_method,
            "gateway_response_code":  gw_code,
            "gateway_transaction_id": gtid,
        })

    df_chunk = pd.DataFrame(chunk)

    # Anomalia: 0.3% duplicatas exatas (webhook duplo do gateway)
    dups     = df_chunk.sample(frac=0.003, random_state=chunk_num)
    df_chunk = pd.concat([df_chunk, dups], ignore_index=True)

    # Salva em JSON Lines (JSONL) — append por chunk para poupar RAM
    # orient="records" + lines=True = um objeto JSON por linha
    df_chunk.to_json(
        f"{OUTPUT_DIR}/payments.jsonl",
        orient="records",
        lines=True,
        date_format="iso",
        force_ascii=False,
        mode="w" if first_chunk else "a",
    )
    first_chunk     = False
    total_payments += len(df_chunk)
    print(f"    chunk {chunk_num}/{N_PAYMENTS // CHUNK_SIZE} — {total_payments:,} linhas acumuladas")

print(f"    OK — {total_payments:,} linhas no total")


# =============================================================================
# 5. EVENTS  (2.000.000 linhas — chunks de 100k para poupar RAM)
# =============================================================================
print("[5/5] Gerando events.jsonl ...")
# JSON Lines (JSONL): um objeto JSON por linha
# Simula logs de event tracking do produto (Mixpanel, Amplitude, Segment)
# PySpark le com: spark.read.json("/Volumes/.../events.jsonl")

N_EVENTS   = 2_000_000
CHUNK_SIZE = 100_000

# Lei de Pareto: 20% dos clientes geram 80% dos eventos
all_cids  = list(set(valid_customer_ids))
n_top     = int(len(all_cids) * 0.20)
top_cids  = all_cids[:n_top]
rest_cids = all_cids[n_top:]

# 15% dos clientes sao inativos nos ultimos 60 dias (risco de churn)
cutoff_60d   = END_DATE - timedelta(days=60)
inactive_set = set(random.sample(all_cids, int(len(all_cids) * 0.15)))

# Distribuicao de hora do dia: pico 9h-18h comercial
hour_probs = np.array(
    [0.003]*6 + [0.015]*3 + [0.075]*9 + [0.035]*3 + [0.018]*3
)
hour_probs = hour_probs / hour_probs.sum()

first_chunk  = True
total_events = 0
n_chunks     = N_EVENTS // CHUNK_SIZE

for chunk_num, chunk_start in enumerate(range(0, N_EVENTS, CHUNK_SIZE), 1):
    chunk_n = min(CHUNK_SIZE, N_EVENTS - chunk_start)
    chunk   = []

    for _ in range(chunk_n):
        # Pareto: 80% dos eventos vem dos top 20% de clientes
        cid = random.choice(top_cids) if random.random() < 0.80 \
              else random.choice(rest_cids)

        # Clientes inativos nao geram eventos apos cutoff
        ev_end = cutoff_60d if cid in inactive_set else END_DATE
        ev_date = rand_ts(START_DATE, ev_end)

        hour    = int(np.random.choice(range(24), p=hour_probs))
        ev_date = ev_date.replace(hour=hour, minute=random.randint(0, 59))

        ev_type = random.choice(EVENT_TYPES)
        feature = None if ev_type == "login" else random.choice(FEATURES)
        platform = "api" if ev_type == "api_call" else \
                   random.choice(["web"]*60 + ["mobile"]*30 + ["api"]*10)

        # Anomalia: 2% user_id nulo (evento de sistema/bot)
        user_id = None if random.random() < 0.02 \
                  else f"USR-{cid[:8]}-{random.randint(1, 4)}"

        # Anomalia: 3% timestamps com timezone inconsistente
        if random.random() < 0.03:
            fmt = random.choice([
                "%Y-%m-%dT%H:%M:%S",           # sem timezone
                "%Y-%m-%dT%H:%M:%S-03:00",     # horario Brasilia
                "%Y-%m-%dT%H:%M:%SZ",           # UTC
            ])
            ts = ev_date.strftime(fmt)
        else:
            ts = ev_date.isoformat()

        # Anomalia: 0.05% rajada impossivel (500+ eventos no mesmo minuto)
        session_id = f"SES-{random.randint(100000, 999999)}"
        if user_id and random.random() < 0.0005:
            ts = ev_date.strftime("%Y-%m-%dT%H:%M:00")  # mesmo minuto fixo

        # Anomalia: 2% usam lgpd_ids (clientes deletados ainda aparecem em logs)
        if random.random() < 0.02:
            cid = random.choice(lgpd_ids)

        chunk.append({
            "event_id":     uid(),
            "customer_id":  cid,
            "user_id":      user_id,
            "event_type":   ev_type,
            "event_date":   ts,
            "session_id":   session_id,
            "feature_name": feature,
            "platform":     platform,
        })

    df_chunk = pd.DataFrame(chunk)
    # Salva em JSON Lines (JSONL) — append por chunk para poupar RAM
    df_chunk.to_json(
        f"{OUTPUT_DIR}/events.jsonl",
        orient="records",
        lines=True,
        date_format="iso",
        force_ascii=False,
        mode="w" if first_chunk else "a",
    )
    first_chunk   = False
    total_events += len(df_chunk)
    print(f"    chunk {chunk_num}/{n_chunks} — {total_events:,} linhas acumuladas")

print(f"    OK — {total_events:,} linhas no total")


# =============================================================================
# RELATORIO DE VALIDACAO
# =============================================================================
print("\n" + "="*62)
print("  RELATORIO DE VALIDACAO")
print("="*62)

files = {
    "customers":     f"{OUTPUT_DIR}/customers.csv",
    "acquisition":   f"{OUTPUT_DIR}/acquisition.csv",
    "subscriptions": f"{OUTPUT_DIR}/subscriptions.csv",
    "payments":      f"{OUTPUT_DIR}/payments.jsonl",
    "events":        f"{OUTPUT_DIR}/events.jsonl",
}

total_rows = 0
print(f"\n  {'Dataset':<18} {'Linhas':>10}  {'Tamanho':>9}")
print(f"  {'-'*40}")
for name, path in files.items():
    n    = sum(1 for _ in open(path, encoding="utf-8")) - 1
    size = os.path.getsize(path) / 1_048_576
    print(f"  {name:<18} {n:>10,}  {size:>7.1f} MB")
    total_rows += n
print(f"  {'-'*40}")
print(f"  {'TOTAL':<18} {total_rows:>10,}")

print("\n  Anomalias — amostragem de validacao:")
df_c = pd.read_csv(files["customers"])
df_s = pd.read_csv(files["subscriptions"])
df_p = pd.read_json(files["payments"], lines=True, nrows=60_000)

null_cr  = df_c["created_at"].isna().sum()
dup_cid  = df_c.duplicated("customer_id").sum()
br_noste = df_c[(df_c["country"]=="Brasil") & df_c["state"].isna()].shape[0]
print(f"  customers  created_at nulo:        {null_cr:>5,}  ({null_cr/len(df_c)*100:.1f}% — esperado ~2%)")
print(f"  customers  customer_id duplicado:  {dup_cid:>5,}  ({dup_cid/len(df_c)*100:.1f}% — esperado ~1%)")
print(f"  customers  Brasil sem state:       {br_noste:>5,}  ({br_noste/len(df_c)*100:.1f}% — esperado ~3%)")

no_rsn = df_s[(df_s["status"]=="churned") & df_s["cancellation_reason"].isna()].shape[0]
neg_m  = (df_s["mrr"] < 0).sum()
print(f"  subs       churned sem reason:     {no_rsn:>5,}  ({no_rsn/len(df_s)*100:.1f}% — esperado ~6%)")
print(f"  subs       MRR negativo:           {neg_m:>5,}  ({neg_m/len(df_s)*100:.1f}% — esperado ~0.5%)")

zero_p = df_p[(df_p["status"]=="paid") & (df_p["amount"]==0)].shape[0]
no_gtid= df_p[(df_p["status"]=="failed") & df_p["gateway_transaction_id"].isna()].shape[0]
print(f"  payments   paid amount=0:          {zero_p:>5,}  ({zero_p/len(df_p)*100:.1f}% — esperado ~0.2%)")
print(f"  payments   failed sem gtid:        {no_gtid:>5,}  ({no_gtid/len(df_p)*100:.1f}% — esperado ~2%)")

print("\n  Arquivos salvos em:")
for path in files.values():
    print(f"    {path}")

print(f"""
  Proximo passo:
    1. Abra o Databricks Community Edition
    2. Va em Catalog -> Volumes -> Create Volume
    3. Faca upload dos 5 arquivos da pasta saas_data/
       - customers.csv, acquisition.csv, subscriptions.csv  (CSV)
       - payments.jsonl, events.jsonl                        (JSON Lines)
    4. Importe os notebooks Bronze -> Silver -> Gold
""")
print("="*62)

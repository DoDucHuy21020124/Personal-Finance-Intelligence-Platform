import json
import random
import re
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from faker import Faker
from tqdm import tqdm

# ─────────────────────────────────────────────────────────────
# Setup
# ─────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "generator_config.yaml"
OUTPUT_DIR = BASE_DIR / "output"
OFFLINE_DIR = OUTPUT_DIR / "offline"
STREAMING_DIR = OUTPUT_DIR / "streaming"
FEATURES_DIR = OUTPUT_DIR / "features"


def load_config(path: Path):
    if not path.exists():
        raise FileNotFoundError(
            f"Config file not found: {path}. Expected generator_config.yaml next to generator.py."
        )
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def parse_burst_windows(window_specs: list[str]):
    windows = []
    for spec in window_specs:
        start_text, end_text = spec.split("-", 1)
        start_hour, start_minute = map(int, start_text.split(":"))
        end_hour, end_minute = map(int, end_text.split(":"))
        start_total = start_hour * 60 + start_minute
        end_total = end_hour * 60 + end_minute
        if end_total <= start_total:
            raise ValueError(f"Invalid burst window: {spec}")
        windows.append((start_total, end_total))
    return windows

fake = Faker("vi_VN")

cfg = load_config(CONFIG_PATH)

random.seed(cfg["random_seed"])
np.random.seed(cfg["random_seed"])
fake.seed_instance(cfg["random_seed"])

for d in [OFFLINE_DIR, STREAMING_DIR, FEATURES_DIR]:
    d.mkdir(parents=True, exist_ok=True)

END_DATE = datetime.fromisoformat(cfg.get("end_date"))
START_DATE = END_DATE - timedelta(days=cfg["days_history"])
SCHEMA_CHANGE_OLD_RATIO = float(cfg.get("schema_change_old_ratio", 0.60))
SCHEMA_CHANGE_TS = START_DATE + (END_DATE - START_DATE) * SCHEMA_CHANGE_OLD_RATIO

# ─────────────────────────────────────────────────────────────
# Reference Data
# ─────────────────────────────────────────────────────────────
CITIES = {
    "Ho Chi Minh City": 0.45,
    "Ha Noi":           0.30,
    "Da Nang":          0.10,
    "Hai Phong":        0.08,
    "Can Tho":          0.07,
}

GENDERS       = ["male", "female", "other"]
OCCUPATIONS   = ["employee", "student", "freelancer", "business_owner", "retired"]
INCOME_RANGES = ["under_5M", "5M_to_15M", "15M_to_30M", "above_30M"]

ACCOUNT_TYPES = ["bank", "e_wallet", "cash", "credit_card"]
PROVIDERS = {
    "bank":     ["Vietcombank", "Techcombank", "BIDV", "VPBank", "MBBank"],
    "e_wallet": ["MoMo", "ZaloPay", "VNPay"],
    "cash":     ["cash"],
    "credit_card": ["Vietcombank", "Techcombank", "BIDV", "VPBank", "MBBank"]
}

# (category_id, category_name)
CATEGORIES = [
    (1, "food"),
    (2, "shopping"),
    (3, "transfer"),
    (4, "transport"),
    (5, "entertainment"),
    (6, "health"),
    (7, "education"),
    (8, "utilities"),
    (9, "income")
]
CATEGORY_WEIGHTS = [0.30, 0.25, 0.15, 0.10, 0.07, 0.05, 0.04, 0.03, 0.01]
CATEGORY_ID_MAP = {category_seq: f"CAT_{category_seq:03d}" for category_seq, _ in CATEGORIES}

PAYMENT_METHODS = ["bank_transfer", "e_wallet", "card", "cash", "credit_card"]

# Merchant name pools per category
MERCHANT_NAMES = {
    1: ["Highlands Coffee", "The Coffee House", "Phuc Long", "KFC", "Lotteria", "Bun Bo Hue Ba Tam"],
    2: ["Shopee", "Lazada", "AEON Mall", "Vincom", "Uniqlo", "H&M"],
    3: [],   # transfer — no merchant
    4: ["Grab", "Be", "Xanh SM", "Mai Linh"],
    5: ["CGV", "BHD Star", "Netflix", "Spotify", "Steam"],
    6: ["Vinmec", "FV Hospital", "Pharmacity", "Guardian"],
    7: ["IELTS Fighter", "Udemy", "Coursera", "Topica"],
    8: ["EVN", "VNPT", "Viettel", "Saigon Water"],
    9: ["Salary", "Freelance", "Investment", "Gift"],
}

# Spending range (VND) per category
AMOUNT_RANGES = {
    1: (20_000,    300_000),
    2: (50_000,  5_000_000),
    3: (100_000, 20_000_000),
    4: (20_000,    500_000),
    5: (50_000,  1_000_000),
    6: (100_000, 3_000_000),
    7: (200_000, 5_000_000),
    8: (50_000,  2_000_000),
    9: (500_000, 50_000_000),
}

BURST_WINDOWS = parse_burst_windows(cfg.get("burst_windows"))
FEATURE_REFRESH_MINUTES = cfg.get("feature_refresh_minutes")

# ─────────────────────────────────────────────────────────────
# Generators
# ─────────────────────────────────────────────────────────────

def make_instance_id(prefix: str, number: int, width: int = 6):
    return f"{prefix}_{number:0{width}d}"


def maybe_apply_whitespace(value: str, probability: float = 0.18):
    if random.random() >= probability:
        return value
    return f"{' ' * random.randint(1, 2)}{value}{' ' * random.randint(1, 2)}"


def maybe_apply_case_noise(value: str, probability: float = 0.20):
    if random.random() >= probability:
        return value
    style = random.choice(["upper", "lower", "title"])
    if style == "upper":
        return value.upper()
    if style == "lower":
        return value.lower()
    return value.title()


def maybe_unnormalize_email(email: str):
    noisy_email = maybe_apply_case_noise(email, probability=0.25)
    return maybe_apply_whitespace(noisy_email, probability=0.15)


def format_amount_text(amount: float | int):
    amount_value = float(amount)
    if random.random() >= 0.28:
        return str(int(amount_value)) if amount_value.is_integer() else f"{amount_value:.2f}"

    abs_value = abs(amount_value)
    formatted = f"{abs_value:,.0f}"
    negative = amount_value < 0
    pattern = random.choice(["prefix_vnd", "suffix_vnd", "plain_text", "paren"])
    if pattern == "prefix_vnd":
        return f"{'-' if negative else ''}VND {formatted}"
    if pattern == "suffix_vnd":
        return f"{'-' if negative else ''}{formatted} vnd"
    if pattern == "paren" and negative:
        return f"({formatted})"
    return f"{'-' if negative else ''}{formatted}"


def parse_amount(value):
    if pd.isna(value):
        return np.nan
    if isinstance(value, (int, float, np.integer, np.floating)):
        return float(value)

    text = str(value).strip()
    negative = text.startswith("-") or (text.startswith("(") and text.endswith(")"))
    cleaned = re.sub(r"[^0-9.,]", "", text).replace(",", "")
    if not cleaned:
        return np.nan

    amount_value = float(cleaned)
    return -amount_value if negative else amount_value


def normalize_transactions_for_analytics(transactions: pd.DataFrame):
    normalized = transactions.copy()
    normalized["transaction_ts"] = pd.to_datetime(normalized["transaction_ts"])
    normalized["amount"] = normalized["amount"].apply(parse_amount)
    return normalized


def generate_users(n: int):
    print(f"  Generating {n:,} users...")
    cities = list(CITIES.keys())
    city_weights = list(CITIES.values())

    # Income skew configuration
    skew_ratio = float(cfg.get("skew_ratio_top_income", 0.75))
    top_income = cfg.get("top_income_segment", INCOME_RANGES[1])
    other_income_count = max(1, len(INCOME_RANGES) - 1)
    other_weight = (1.0 - skew_ratio) / other_income_count
    income_weights = [
        (skew_ratio if ir == top_income else other_weight)
        for ir in INCOME_RANGES
    ]

    rows = []
    for i in tqdm(range(1, n + 1), desc="Generating users"):
        rows.append({
            "raw_id":       i,
            "user_id":      make_instance_id("USR", i),
            "name":         maybe_apply_whitespace(maybe_apply_case_noise(fake.name(), probability=0.18)),
            # keep city distribution realistic but do not use it as the main skew
            "city":         maybe_apply_case_noise(random.choices(cities, weights=city_weights)[0], probability=0.12),
            "birthday":     fake.date_of_birth(minimum_age=18, maximum_age=65),
            "gender":       maybe_apply_case_noise(random.choice(GENDERS), probability=0.15),
            "email":        maybe_unnormalize_email(fake.email()),
            # apply configured income-range skew
            "income_range": maybe_apply_case_noise(random.choices(INCOME_RANGES, weights=income_weights)[0], probability=0.18),
            "created_ts":   fake.date_time_between(START_DATE, END_DATE),
        })
    return pd.DataFrame(rows)


def generate_linked_accounts(users: pd.DataFrame):
    print("  Generating linked accounts...")
    rows = []
    raw_id = 1
    for _, u in tqdm(users.iterrows(), total=len(users), desc="Generating linked accounts"):
        n_accounts = random.choices([1, 2, 3], weights=[0.4, 0.4, 0.2])[0]
        acc_types  = random.sample(ACCOUNT_TYPES, min(n_accounts, len(ACCOUNT_TYPES)))
        for acc_type in acc_types:
            rows.append({
                "raw_id":       raw_id,
                "account_id":   make_instance_id("ACC", raw_id),
                "user_id":      u["user_id"],
                "account_type": maybe_apply_case_noise(acc_type, probability=0.10),
                "provider":     maybe_apply_whitespace(maybe_apply_case_noise(random.choice(PROVIDERS[acc_type]), probability=0.18)),
                "currency":     maybe_apply_case_noise("VND", probability=0.22),
                "created_ts":   u["created_ts"] + timedelta(minutes=random.randint(1, 60)) 
            })
            raw_id += 1
    return pd.DataFrame(rows)


def generate_categories():
    print("  Generating categories...")
    return pd.DataFrame([
        {
            "raw_id": raw_id,
            "category_id": CATEGORY_ID_MAP[cid],
            "category_name": maybe_apply_case_noise(cname, probability=0.10),
            "created_ts": START_DATE,
        }
        for raw_id, (cid, cname) in enumerate(CATEGORIES, start=1)
    ])


def generate_merchants(n: int):
    print(f"  Generating {n:,} merchants...")
    rows = []
    raw_id = 1

    # Add well-known merchants first
    for cat_id, cat_name in CATEGORIES:
        for name in MERCHANT_NAMES.get(cat_id, []):
            rows.append({
                "raw_id":        raw_id,
                "merchant_id":   make_instance_id("MCH", raw_id),
                "merchant_name": maybe_apply_whitespace(maybe_apply_case_noise(name, probability=0.16)),
                "categories":    maybe_apply_case_noise(cat_name, probability=0.10),
                "is_online":     cat_id in [2, 5, 7],
                "created_ts":    START_DATE + timedelta(days=random.randint(0, 10)),
            })
            raw_id += 1

    # Fill remainder with synthetic merchants
    while raw_id <= n:
        cat_id, cat_name = random.choices(CATEGORIES, weights=CATEGORY_WEIGHTS)[0]
        rows.append({
            "raw_id":        raw_id,
            "merchant_id":   make_instance_id("MCH", raw_id),
            "merchant_name": maybe_apply_whitespace(maybe_apply_case_noise(fake.company(), probability=0.16)),
            "categories":    maybe_apply_case_noise(cat_name, probability=0.10),
            "is_online":     random.random() < 0.3,
            "created_ts":    fake.date_time_between(START_DATE, END_DATE),
        })
        raw_id += 1

    return pd.DataFrame(rows)


def generate_transactions(
    n: int,
    users: pd.DataFrame,
    accounts: pd.DataFrame,
    merchants: pd.DataFrame,
):
    print(f"  Generating {n:,} transactions...")

    user_ids      = users["user_id"].tolist()
    user_accounts = accounts.groupby("user_id")["account_id"].apply(list).to_dict()
    merchants_lookup = merchants.copy()
    merchants_lookup["categories_clean"] = merchants_lookup["categories"].astype(str).str.strip().str.lower()
    cat_merchants = merchants_lookup.groupby("categories_clean")["merchant_id"].apply(list).to_dict()

    rows = []
    next_raw_id = 1
    for txn_id in tqdm(range(1, n + 1), desc="Generating transactions"):
        user_id    = random.choice(user_ids)
        account_id = random.choice(user_accounts.get(user_id, [make_instance_id("ACC", 1)]))
        txn_ts     = fake.date_time_between(START_DATE, END_DATE)

        cat_id, cat_name = random.choices(CATEGORIES, weights=CATEGORY_WEIGHTS)[0]
        category_id = CATEGORY_ID_MAP[cat_id]

        # merchant_id is NULL for transfers/savings or randomly absent (5%)
        if cat_name in ["transfer", "saving"] or random.random() < 0.05:
            merchant_id = None
        else:
            pool = cat_merchants.get(cat_name.lower(), [])
            merchant_id = random.choice(pool) if pool else None

        # Amount — keep category-specific ranges deterministic and configurable.
        lo, hi = AMOUNT_RANGES[cat_id]
        amount = round(random.uniform(lo, hi), -3)
        amount = abs(amount) if cat_name == "income" else -abs(amount)

        transaction = {
            "raw_id":         next_raw_id,
            "transaction_id": make_instance_id("TXN", txn_id, width=8),
            "user_id":        user_id,
            "account_id":     account_id,
            "merchant_id":    merchant_id,
            "transaction_ts": txn_ts,
            "category_id":    category_id,
            "amount":         format_amount_text(amount),
        }

        # Schema evolution: NULL for the oldest portion of the timeline.
        if txn_ts >= SCHEMA_CHANGE_TS:
            is_recurring   = random.random() < 0.15
            payment_method = random.choice(PAYMENT_METHODS)
            transaction["is_recurring"] = is_recurring
            transaction["payment_method"] = maybe_apply_case_noise(payment_method.replace("_", " "), probability=0.22)

        rows.append(transaction)
        next_raw_id += 1

    df = pd.DataFrame(rows)

    # Inject offline duplicates (same transaction_id, re-appended rows)
    n_dupes   = int(len(df) * cfg["duplicate_rate_offline"])
    dupe_rows = df.sample(n=n_dupes, random_state=cfg["random_seed"]).copy()
    dupe_rows["raw_id"] = range(next_raw_id, next_raw_id + n_dupes)
    df = pd.concat([df, dupe_rows], ignore_index=True)
    print(f"    Injected {n_dupes:,} duplicate transactions ({cfg['duplicate_rate_offline']*100:.1f}%)")

    return df


def generate_budgets(users: pd.DataFrame):
    print("  Generating budgets...")
    rows = []
    raw_id = 1
    budget_categories = [1, 2, 4, 5]  # food, shopping, transport, entertainment

    income_limits = {
        "under_5M":    1_000_000,
        "5M_to_15M":   3_000_000,
        "15M_to_30M":  6_000_000,
        "above_30M":  10_000_000,
    }

    for _, u in tqdm(users.iterrows(), total=len(users), desc="Generating budgets"):
        chosen_cats = random.sample(budget_categories, random.randint(1, 3))
        current = START_DATE.replace(day=1)
        while current <= END_DATE:
            for cat_id in chosen_cats:
                base  = income_limits.get(str(u["income_range"]), 3_000_000)
                limit = round(base * random.uniform(0.5, 1.5), -5)
                rows.append({
                    "raw_id":       raw_id,
                    "budget_id":    make_instance_id("BDG", raw_id),
                    "user_id":      u["user_id"],
                    "category_id":  CATEGORY_ID_MAP[cat_id],
                    "budget_month": current.date().replace(day=1),
                    "limit_amount": format_amount_text(limit),
                    "created_ts":   current,
                })
                raw_id += 1
            # Advance to next month
            current = (current.replace(day=28) + timedelta(days=4)).replace(day=1)

    return pd.DataFrame(rows)


def generate_streaming_events(
    users: pd.DataFrame,
    transactions: pd.DataFrame,
    budgets: pd.DataFrame,
):
    print("  Generating streaming events...")

    user_ids     = users["user_id"].tolist()
    txn_ids      = transactions["transaction_id"].tolist()
    budget_ids   = budgets["budget_id"].tolist() if len(budgets) > 0 else [make_instance_id("BDG", 1)]
    # merchant_ids = merchants["merchant_id"].tolist()
    cat_ids      = [CATEGORY_ID_MAP[c[0]] for c in CATEGORIES]

    event_types   = ["transaction_created", "category_edited", "budget_created",
                     "budget_exceeded", "account_linked"]
    event_weights = [0.40, 0.20, 0.15, 0.15, 0.10]

    active_start_hour = int(cfg.get("stream_active_start_hour", 6))
    active_hours = int(cfg.get("stream_active_hours", 16))
    active_minutes = active_hours * 60
    base_events_per_min = cfg["base_events_per_min"]

    events   = []
    event_id = 1

    for day_offset in tqdm(range(cfg["days_history"]), desc="Generating streaming events"):
        current_date = START_DATE + timedelta(days=day_offset)
        day_start = current_date.replace(
            hour=active_start_hour,
            minute=0,
            second=0,
            microsecond=0,
        )

        for minute_offset in tqdm(range(active_minutes), desc="Generating events for the day"):
            current_minute = day_start + timedelta(minutes=minute_offset)
            minute_of_day = current_minute.hour * 60 + current_minute.minute
            in_burst_window = any(start <= minute_of_day < end for start, end in BURST_WINDOWS)
            minute_rate = base_events_per_min * (cfg["burst_multiplier"] if in_burst_window else 1)
            n_events = int(np.random.poisson(minute_rate))

            for _ in tqdm(range(n_events), desc="Generating events"):
                user_id = random.choice(user_ids)
                event_type = random.choices(event_types, weights=event_weights)[0]

                event_ts = current_minute.replace(second=random.randint(0, 59))

                # Late arrival: 12% of events
                if random.random() < cfg["late_arrival_rate"]:
                    delay_sec = random.randint(*cfg["late_delay_min_max"])
                    created_ts = event_ts + timedelta(seconds=delay_sec)
                else:
                    # created_ts = event_ts + timedelta(seconds=random.randint(1, 10))
                    created_ts = event_ts

                event = {
                    "event_id":        f"EVT_{event_id:08d}",
                    "event_type":      event_type,
                    "event_ts":        event_ts.isoformat(),
                    "created_ts":      created_ts.isoformat(),
                    "user_id":         user_id,
                    "session_id":      f"sess_{random.randint(100_000, 999_999)}",
                    "device_type":     random.choices(
                        ["mobile_android", "mobile_ios", "web"],
                        weights=[0.55, 0.30, 0.15],
                    )[0],
                    # burst flag intentionally not included in event payload
                    # Nullable fields (populated per event_type below)
                    "transaction_id": None,
                    "account_id":     None,
                    "amount":         None,
                    "category_id":    None,
                    "merchant_id":    None,
                    "budget_id":      None,
                    "limit_amount":   None,
                    "account_type":   None,
                    "provider":       None,
                    
                }

                # Populate nullable fields based on event_type
                if event_type == "transaction_created":
                    cat_id, _ = random.choices(CATEGORIES, weights=CATEGORY_WEIGHTS)[0]

                    # It should use information from transaction table
                    txn_id = random.choice(txn_ids)
                    txn = transactions[transactions["transaction_id"] == txn_id].iloc[0]

                    event.update({
                        "transaction_id": txn_id,
                        "amount":         round(parse_amount(txn["amount"]), -3),
                        "category_id":    txn["category_id"],
                        "merchant_id":    txn["merchant_id"],
                        "account_id":     txn["account_id"],
                    })

                elif event_type == "category_edited":
                    _, new_cat = random.sample(cat_ids, 2)
                    # update new category for a transaction
                    txn_id = random.choice(txn_ids)
                    event.update({
                        "transaction_id": txn_id,
                        "category_id":    new_cat,
                    })

                elif event_type == "budget_created":
                    cat_id = CATEGORY_ID_MAP[random.choice([1, 2, 4, 5])]
                    event.update({
                        "budget_id":    random.choice(budget_ids),
                        "category_id":  cat_id,
                        "limit_amount": round(random.uniform(500_000, 10_000_000), -5),
                    })

                elif event_type == "budget_exceeded":
                    cat_id = CATEGORY_ID_MAP[random.choice([1, 2, 4, 5])]
                    limit  = round(random.uniform(500_000, 5_000_000), -5)
                    event.update({
                        "budget_id":    random.choice(budget_ids),
                        "category_id":  cat_id,
                        "limit_amount": limit,
                        "amount":       round(limit * random.uniform(1.05, 1.5), -3),
                    })

                elif event_type == "account_linked":
                    acc_type = random.choice(ACCOUNT_TYPES)
                    event.update({
                        "account_type": acc_type,
                        "provider":     random.choice(PROVIDERS[acc_type]),
                    })

                events.append(event)
                event_id += 1

    # Inject streaming duplicates
    n_dupes = int(len(events) * cfg["duplicate_rate_stream"])
    for orig in random.sample(events, n_dupes):
        dupe           = orig.copy()
        delay_sec      = random.randint(*cfg["duplicate_delay_seconds"])
        orig_created   = datetime.fromisoformat(orig["created_ts"])
        dupe["created_ts"] = (orig_created + timedelta(seconds=delay_sec)).isoformat()
        events.append(dupe)

    events.sort(
        key=lambda event: (
            datetime.fromisoformat(event["created_ts"]),
        )
    )
    print(f"    Generated {len(events):,} streaming events (including {n_dupes:,} duplicates)")
    return events


# ─────────────────────────────────────────────────────────────
# I/O Helpers
# ─────────────────────────────────────────────────────────────

def save_parquet(df: pd.DataFrame, path: Path, partition_cols=None):
    # Ensure output directory exists
    if partition_cols:
        path.mkdir(parents=True, exist_ok=True)
        pq.write_to_dataset(pa.Table.from_pandas(df), root_path=str(path),
                            partition_cols=partition_cols)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)
    print(f"    Saved {path}: {len(df):,} rows")


def save_streaming(events: list, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False, default=str) + "\n")
    print(f"    Saved {path}: {len(events):,} events")

def build_offline_feature_table(
    users: pd.DataFrame,
    transactions: pd.DataFrame,
    snapshot_ts: datetime,
):
    category_lookup = {CATEGORY_ID_MAP[cid]: cname for cid, cname in CATEGORIES}
    cutoff_30d = snapshot_ts - timedelta(days=30)

    txn_clean = normalize_transactions_for_analytics(
        transactions.drop_duplicates(subset=["transaction_id"]).copy()
    )

    recent_txn = txn_clean[txn_clean["transaction_ts"] >= cutoff_30d].copy()
    recent_txn["spend_amount"] = recent_txn["amount"].abs()
    spending_txn = recent_txn[recent_txn["amount"] < 0].copy()

    offline = pd.DataFrame({"user_id": users["user_id"]}).sort_values("user_id").set_index("user_id")

    offline["f_user_total_spend_30d"] = 0.0
    offline["f_user_distinct_categories_30d"] = 0
    offline["f_user_top_category_30d"] = "unknown"
    # offline["f_user_budget_exceed_count_30d"] = 0
    offline["f_user_recurring_txn_ratio_30d"] = 0.0

    if len(spending_txn) > 0:
        spend_group = spending_txn.groupby("user_id")
        offline["f_user_total_spend_30d"] = spend_group["spend_amount"].sum()
        offline["f_user_avg_txn_amount_30d"] = spend_group["spend_amount"].mean()
        offline["f_user_distinct_categories_30d"] = spend_group["category_id"].nunique()

        cat_spend = (
            spending_txn.groupby(["user_id", "category_id"])["spend_amount"]
            .sum()
            .reset_index()
            .sort_values(["user_id", "spend_amount"], ascending=[True, False])
            .drop_duplicates("user_id")
        )
        top_category = cat_spend.set_index("user_id")["category_id"].map(category_lookup)
        offline["f_user_top_category_30d"] = top_category

    # budget_events = {}
    # for e in events:
    #     event_ts = datetime.fromisoformat(e["event_ts"])
    #     if event_ts < cutoff_30d:
    #         continue
    #     if e["event_type"] == "budget_exceeded":
    #         user_id = e["user_id"]
    #         budget_events[user_id] = budget_events.get(user_id, 0) + 1

    # if budget_events:
    #     offline["f_user_budget_exceed_count_30d"] = pd.Series(budget_events)

    offline["f_user_total_spend_30d"] = offline["f_user_total_spend_30d"].fillna(0.0)
    offline["f_user_avg_txn_amount_30d"] = offline["f_user_avg_txn_amount_30d"].fillna(0.0)
    offline["f_user_distinct_categories_30d"] = offline["f_user_distinct_categories_30d"].fillna(0).astype(int)
    offline["f_user_top_category_30d"] = offline["f_user_top_category_30d"].fillna("unknown")
    # offline["f_user_budget_exceed_count_30d"] = offline["f_user_budget_exceed_count_30d"].fillna(0).astype(int)

    return offline.reset_index()


def build_streaming_feature_table(
    users: pd.DataFrame,
    events: list,
    snapshot_ts: datetime,
):
    cutoff_1h = snapshot_ts - timedelta(hours=1)
    stream_counts = {}
    stream_spend = {}
    stream_edit_counts = {}
    stream_budget_flag = {}
    stream_burst_flag = {}
    # Precompute burst windows

    for e in events:
        event_ts = datetime.fromisoformat(e["event_ts"])
        if event_ts < cutoff_1h:
            continue

        user_id = e["user_id"]
        event_type = e["event_type"]

        if event_type == "transaction_created":
            stream_counts[user_id] = stream_counts.get(user_id, 0) + 1
            amount = e.get("amount")
            stream_spend[user_id] = stream_spend.get(user_id, 0.0) + abs(float(amount))
        elif event_type == "category_edited":
            stream_edit_counts[user_id] = stream_edit_counts.get(user_id, 0) + 1
        elif event_type == "budget_exceeded":
            stream_budget_flag[user_id] = stream_budget_flag.get(user_id, 0) + 1

        minute_of_day = event_ts.hour * 60 + event_ts.minute
        in_burst_window = any(start <= minute_of_day < end for start, end in BURST_WINDOWS)
        if in_burst_window:
            stream_burst_flag[user_id] = 1

    streaming = pd.DataFrame({"user_id": users["user_id"]}).sort_values("user_id").set_index("user_id")
    streaming["f_stream_txn_count_1h"] = pd.Series(stream_counts)
    streaming["f_stream_total_spend_1h"] = pd.Series(stream_spend)
    streaming["f_stream_budget_exceeded_count_1h"] = pd.Series(stream_budget_flag)
    streaming["f_stream_burst_activity_flag"] = pd.Series(stream_burst_flag)
    streaming["f_stream_category_edit_rate_1h"] = 0.0

    streaming["f_stream_txn_count_1h"] = streaming["f_stream_txn_count_1h"].fillna(0).astype(int)
    streaming["f_stream_total_spend_1h"] = streaming["f_stream_total_spend_1h"].fillna(0.0)
    streaming["f_stream_budget_exceeded_count_1h"] = streaming["f_stream_budget_exceeded_count_1h"].fillna(0).astype(int)
    streaming["f_stream_burst_activity_flag"] = streaming["f_stream_burst_activity_flag"].fillna(0).astype(int)

    if len(stream_edit_counts) > 0:
        edit_series = pd.Series(stream_edit_counts)
        streaming["_stream_edit_count"] = edit_series
        streaming["f_stream_category_edit_rate_1h"] = (
            streaming["_stream_edit_count"].fillna(0) / streaming["f_stream_txn_count_1h"].replace(0, np.nan)
        ).fillna(0.0)
        streaming = streaming.drop(columns=["_stream_edit_count"])

    return streaming.reset_index()


def build_feature_table(
    users: pd.DataFrame,
    transactions: pd.DataFrame,
    events: list,
    snapshot_ts: datetime | None = None,
):
    print("  Building feature table...")
    snapshot_ts = snapshot_ts or END_DATE

    offline_features = build_offline_feature_table(users, transactions, snapshot_ts)
    streaming_features = build_streaming_feature_table(users, events, snapshot_ts)

    features = offline_features.merge(
        streaming_features,
        on="user_id",
        how="left",
        suffixes=("", "_stream"),
        validate="one_to_one",
    )
    features["feature_snapshot_ts"] = snapshot_ts
    return features


# ─────────────────────────────────────────────────────────────
# Quality Report
# ─────────────────────────────────────────────────────────────

def print_quality_report(users, accounts, transactions, budgets, events):
    sep = "=" * 60
    print(f"\n{sep}")
    print("DATA QUALITY REPORT")
    print(sep)

    # ── Offline ──────────────────────────────────────────────
    print("\n[OFFLINE]")
    txn_clean  = normalize_transactions_for_analytics(
        transactions.drop_duplicates(subset=["transaction_id"]).copy()
    )
    n_dupes    = len(transactions) - len(txn_clean)
    top_income_segment = cfg.get("top_income_segment", "5M_to_15M")
    top_income_share = users["income_range"].value_counts(normalize=True).get(top_income_segment, 0.0)
    top3_cat   = txn_clean["category_id"].value_counts(normalize=True).head(3).sum()
    null_recur = transactions["is_recurring"].isna().sum()
    null_pay   = transactions["payment_method"].isna().sum()

    print(f"  Users                          : {len(users):>10,}")
    print(f"  Linked accounts                : {len(accounts):>10,}")
    print(f"  Transactions (before dedup)    : {len(transactions):>10,}")
    print(f"  Transactions (after dedup)     : {len(txn_clean):>10,}")
    print(f"  Duplicate rate                 : {n_dupes/len(transactions)*100:>9.1f}%  (target 2.0%)")
    print(f"  Income skew — {top_income_segment:<12} : {top_income_share*100:>9.1f}%  (target {cfg.get('skew_ratio_top_income')*100:.0f}%)")
    print(f"  Category skew — top 3          : {top3_cat*100:>9.1f}%  (target 70%)")
    print(f"  NULL is_recurring (schema evo) : {null_recur:>10,}  ({null_recur/len(transactions)*100:.1f}%)")
    print(f"  NULL payment_method (schema evo): {null_pay:>9,}  ({null_pay/len(transactions)*100:.1f}%)")
    print(f"  Budgets                        : {len(budgets):>10,}")

    # ── Streaming ────────────────────────────────────────────
    print("\n[STREAMING]")
    late_count = sum(
        1 for e in events
        if datetime.fromisoformat(e["created_ts"])
           > datetime.fromisoformat(e["event_ts"])
    )
    active_minutes = int(cfg.get("stream_active_hours", 16)) * 60
    burst_window_minutes = sum(end - start for start, end in BURST_WINDOWS)
    burst_day_count = cfg["days_history"]
    # Count burst events by deriving from event_ts (don't rely on event payload)
    burst_event_count = 0
    for e in events:
        et = datetime.fromisoformat(e["event_ts"])
        minute_of_day = et.hour * 60 + et.minute
        if any(start <= minute_of_day < end for start, end in BURST_WINDOWS):
            burst_event_count += 1
    normal_event_count = len(events) - burst_event_count
    burst_total_minutes = burst_day_count * burst_window_minutes
    normal_total_minutes = cfg["days_history"] * active_minutes - burst_total_minutes
    burst_avg = burst_event_count / burst_total_minutes if burst_total_minutes else 0
    normal_avg = normal_event_count / normal_total_minutes if normal_total_minutes else 0
    burst_ratio = burst_avg / normal_avg if normal_avg else 0

    type_counts = {}
    for e in events:
        type_counts[e["event_type"]] = type_counts.get(e["event_type"], 0) + 1

    print(f"  Total events                   : {len(events):>10,}")
    print(f"  Late arrivals                  : {late_count:>10,}  ({late_count/len(events)*100:.1f}%,  target 12%)")
    burst_window_labels = cfg.get("burst_windows")
    print(f"  Burst windows                  : {', '.join(burst_window_labels)}")
    print(f"  Burst ratio (burst window vs normal) : {burst_ratio:>9.1f}x  (target ~20x)")
    print("\n  Event type distribution:")
    for et, cnt in sorted(type_counts.items()):
        print(f"    {et:<30} {cnt:>8,}  ({cnt/len(events)*100:.1f}%)")

    print(f"\n{sep}\n")


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("Personal Finance Intelligence — Data Generator")
    print("=" * 60)

    print("\n[1/3] Generating offline tables...")
    users        = generate_users(cfg["n_users"])
    accounts     = generate_linked_accounts(users)
    categories   = generate_categories()
    merchants    = generate_merchants(cfg["n_merchants"])
    transactions = generate_transactions(cfg["n_transactions"], users, accounts, merchants)
    budgets      = generate_budgets(users)

    print("\n[2/3] Saving offline tables to Parquet...")
    save_parquet(users, OFFLINE_DIR / "users.parquet")
    save_parquet(accounts, OFFLINE_DIR / "linked_accounts.parquet")
    save_parquet(categories, OFFLINE_DIR / "categories.parquet")
    save_parquet(merchants, OFFLINE_DIR / "merchants.parquet")

    transactions["transaction_date"] = pd.to_datetime(transactions["transaction_ts"]).dt.date.astype(str)
    save_parquet(transactions, OFFLINE_DIR / "transactions", partition_cols=["transaction_date"])
    save_parquet(budgets, OFFLINE_DIR / "budgets", partition_cols=["budget_month"])

    print("\n[3/3] Generating and saving streaming events...")
    events = generate_streaming_events(users, transactions, budgets)
    save_streaming(events, STREAMING_DIR / "events.json")

    # print("\n[4/4] Building and saving feature tables every 15 minutes...")
    # # start_ts = START_DATE
    # end_ts = END_DATE
    # before_minutes = 24 * 60  # 1 day of history for the first snapshot
    # start_ts = end_ts - timedelta(minutes=before_minutes)
    # snapshot_ts = start_ts
    # snapshot_count = 0

    # # Time range in minutes to use tqdm
    # total_minutes = (end_ts - start_ts).total_seconds() / 60

    # for _ in tqdm(range(0, int(total_minutes), FEATURE_REFRESH_MINUTES), desc="Building feature tables"):
    #     features = build_feature_table(users, transactions, events, snapshot_ts)
    #     snapshot_ts += timedelta(minutes=FEATURE_REFRESH_MINUTES)
    #     snapshot_count += 1
    #     save_parquet(features, FEATURES_DIR / f"features_{snapshot_ts.strftime('%Y%m%d_%H%M%S')}.parquet")

    # print(f"    Saved {snapshot_count:,} feature snapshots at {FEATURE_REFRESH_MINUTES}-minute cadence")

    # print_quality_report(users, accounts, transactions, budgets, events)

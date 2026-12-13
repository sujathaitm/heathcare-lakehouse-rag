"""Generates 100K+ synthetic normalized healthcare records for PostgreSQL / Lakehouse ingestion."""
import os
import random
from datetime import datetime, timedelta
import pandas as pd
from faker import Faker
from sqlalchemy import create_engine

fake = Faker()
Faker.seed(42)
random.seed(42)


def generate_members(n_members: int = 20_000) -> pd.DataFrame:
    plans = ["Medicare Advantage HMO", "Medicare Advantage PPO", "Medicaid Managed Care"]
    rows = []
    for idx in range(1, n_members + 1):
        rows.append({
            "member_id": f"MBR-{idx:06d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "ssn": fake.ssn(),
            "dob": fake.date_of_birth(minimum_age=18, maximum_age=90).isoformat(),
            "state": random.choice(["CA", "TX", "FL", "NY", "IL"]),
            "plan_type": random.choice(plans),
            "risk_score": round(random.uniform(0.65, 3.85), 2),
            "updated_at": datetime.utcnow().isoformat(),
        })
    return pd.DataFrame(rows)


def generate_claims(members_df: pd.DataFrame, n_claims: int = 100_000) -> pd.DataFrame:
    member_ids = members_df["member_id"].tolist()
    ndc_codes = [
        ("00002-1433-80", "Trulicity", "GLP-1 Agonist"),
        ("00169-4132-12", "Ozempic", "GLP-1 Agonist"),
        ("00071-0155-23", "Lipitor", "Statin"),
        ("00093-7212-01", "Metformin", "Biguanide"),
        ("00378-1805-01", "Lisinopril", "ACE Inhibitor"),
    ]
    icd10_codes = ["E11.9", "I10", "E78.5", "J45.909", "N18.3"]
    base_date = datetime(2025, 1, 1)

    rows = []
    for idx in range(1, n_claims + 1):
        ndc, drug_name, drug_class = random.choice(ndc_codes)
        billed = round(random.uniform(45.0, 1250.0), 2)
        paid = round(billed * random.uniform(0.65, 0.92), 2)
        service_dt = base_date + timedelta(days=random.randint(0, 364))
        rows.append({
            "claim_id": f"CLM-{idx:07d}",
            "member_id": random.choice(member_ids),
            "claim_type": random.choice(["PHARMACY", "MEDICAL"]),
            "ndc_code": ndc,
            "drug_name": drug_name,
            "drug_class": drug_class,
            "icd10_code": random.choice(icd10_codes),
            "service_date": service_dt.date().isoformat(),
            "billed_amount": billed,
            "paid_amount": paid,
            "adherence_days_supply": random.choice([30, 60, 90]),
        })
    return pd.DataFrame(rows)


def main():
    os.makedirs("data/raw", exist_ok=True)
    members_df = generate_members(20_000)
    claims_df = generate_claims(members_df, 100_000)

    members_df.to_csv("data/raw/members.csv", index=False)
    claims_df.to_csv("data/raw/claims.csv", index=False)

    pg_uri = os.getenv("POSTGRES_URI")
    if pg_uri:
        engine = create_engine(pg_uri)
        members_df.to_sql("members", engine, if_exists="replace", index=False)
        claims_df.to_sql("claims", engine, if_exists="replace", index=False)
        print("Loaded 120,000 records into PostgreSQL.")
    else:
        print("Generated 120,000 synthetic records to data/raw/*.csv")


if __name__ == "__main__":
    main()

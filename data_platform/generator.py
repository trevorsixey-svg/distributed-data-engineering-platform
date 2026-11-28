"""Deterministic synthetic retail event source."""
from __future__ import annotations
import numpy as np
import pandas as pd

def generate_events(n_events: int = 50000, seed: int = 42) -> pd.DataFrame:
    """Generate artificial event records; no real customer data are used."""
    if n_events < 100:
        raise ValueError("n_events must be at least 100")
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2025-01-01", tz="UTC")
    seconds = int(pd.Timedelta(days=180).total_seconds())
    times = start + pd.to_timedelta(rng.integers(0, seconds, n_events), unit="s")
    categories = rng.choice(["grocery", "electronics", "apparel", "home", "beauty", "sports"], n_events, p=[.28,.14,.18,.16,.12,.12])
    channel = rng.choice(["web", "mobile", "store"], n_events, p=[.38,.42,.20])
    category_base = pd.Series(categories).map({"grocery":22,"electronics":180,"apparel":55,"home":95,"beauty":34,"sports":68}).to_numpy()
    amount = np.maximum(.5, rng.lognormal(np.log(category_base), .55)).round(2)
    quantity = rng.integers(1, 6, n_events)
    event_type = rng.choice(["purchase", "refund", "view", "add_to_cart"], n_events, p=[.58,.04,.28,.10])
    amount = np.where(event_type == "view", 0, amount)
    amount = np.where(event_type == "refund", -np.abs(amount), amount)
    # Refunds are legitimate negative-value events in this domain; the event
    # contract permits negative amounts only for explicit refund events.
    region = rng.choice(["north", "south", "east", "west"], n_events)
    frame = pd.DataFrame({
        "event_id":[f"EVT-{i:09d}" for i in range(1,n_events+1)],
        "event_time":times, "customer_token":[f"SYN-C-{x:07d}" for x in rng.integers(1,12000,n_events)],
        "event_type":event_type, "category":categories, "channel":channel,
        "amount":amount, "quantity":quantity, "region":region,
    })
    return frame.sort_values("event_time").reset_index(drop=True)

"""
E-Commerce Transaction Generator.

Generates realistic simulated e-commerce transactions and intentionally
introduces invalid and duplicate records so data quality and deduplication
logic can be tested in downstream stages (Part 2).
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import random
import sys
import uuid

# Allow running directly as `python producer/transaction_generator.py`
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from config.config import (
    CITIES,
    DUPLICATE_TRANSACTION_PROBABILITY,
    INVALID_TRANSACTION_PROBABILITY,
    PAYMENT_METHODS,
    PRODUCT_CATALOG,
)


def create_valid_transaction() -> dict:
    """Create one realistic, valid e-commerce transaction dictionary."""
    category = random.choice(list(PRODUCT_CATALOG.keys()))
    min_price, max_price = PRODUCT_CATALOG[category]
    quantity = random.randint(1, 5)
    unit_price = random.uniform(min_price, max_price)
    amount = round(unit_price * quantity, 2)

    return {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": f"CUST-{random.randint(1000, 1200)}",
        "product_id": f"PROD-{random.randint(100, 150)}",
        "product_category": category,
        "quantity": quantity,
        "amount": amount,
        "city": random.choice(CITIES),
        "payment_method": random.choice(PAYMENT_METHODS),
        "transaction_timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def introduce_invalid_data(transaction: dict) -> dict:
    """Apply one intentional data quality defect to a transaction copy."""
    corrupted = dict(transaction)
    defect_type = random.choice(
        [
            "missing_transaction_id",
            "missing_customer_id",
            "negative_amount",
            "zero_quantity",
            "invalid_category",
            "invalid_payment_method",
            "invalid_timestamp",
        ]
    )

    if defect_type == "missing_transaction_id":
        corrupted["transaction_id"] = None
    elif defect_type == "missing_customer_id":
        corrupted["customer_id"] = ""
    elif defect_type == "negative_amount":
        corrupted["amount"] = round(-random.uniform(10.0, 100.0), 2)
    elif defect_type == "zero_quantity":
        corrupted["quantity"] = 0
    elif defect_type == "invalid_category":
        corrupted["product_category"] = "Unknown"
    elif defect_type == "invalid_payment_method":
        corrupted["payment_method"] = "INVALID_METHOD"
    elif defect_type == "invalid_timestamp":
        corrupted["transaction_timestamp"] = "not-a-valid-timestamp"

    return corrupted


class TransactionGenerator:
    """Stateful transaction generator that tracks recent valid transactions for duplicates."""

    def __init__(
        self,
        invalid_probability: float = INVALID_TRANSACTION_PROBABILITY,
        duplicate_probability: float = DUPLICATE_TRANSACTION_PROBABILITY,
        max_history: int = 50,
    ):
        self.invalid_probability = invalid_probability
        self.duplicate_probability = duplicate_probability
        self.max_history = max_history
        self.recent_valid_transactions: list[dict] = []

    def generate_with_status(self) -> tuple[dict, str]:
        """
        Generate the next transaction along with its simulation label.

        Returns:
            tuple[dict, str]: (transaction_dict, status) where status is
            'valid', 'invalid', or 'duplicate'.
        """
        if (
            self.recent_valid_transactions
            and random.random() < self.duplicate_probability
        ):
            duplicate_tx = dict(random.choice(self.recent_valid_transactions))
            return duplicate_tx, "duplicate"

        transaction = create_valid_transaction()

        if random.random() < self.invalid_probability:
            return introduce_invalid_data(transaction), "invalid"

        self.recent_valid_transactions.append(transaction)
        if len(self.recent_valid_transactions) > self.max_history:
            self.recent_valid_transactions.pop(0)

        return transaction, "valid"

    def generate(self) -> dict:
        """Generate and return only the transaction dictionary."""
        transaction, _ = self.generate_with_status()
        return transaction


def generate_transaction() -> dict:
    """Convenience function to generate a single transaction."""
    return TransactionGenerator().generate()


if __name__ == "__main__":
    print("Generating 10 sample e-commerce transactions...\n")
    generator = TransactionGenerator()
    for index in range(1, 11):
        tx, tx_status = generator.generate_with_status()
        print(f"#{index} [{tx_status.upper()}] {json.dumps(tx)}")

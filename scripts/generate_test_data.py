#!/usr/bin/env python3
"""
Test Data Generator for Financial Transaction Pipeline
Generates realistic transaction data with configurable anomalies
"""

import csv
import random
import argparse
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import List, Dict, Any
from faker import Faker

# Initialize Faker
fake = Faker()
Faker.seed(42)
random.seed(42)


class TransactionGenerator:
    """Generates realistic financial transaction data"""

    def __init__(self, seed: int = 42):
        self.fake = Faker()
        Faker.seed(seed)
        random.seed(seed)

        # Configuration
        self.currencies = ["USD", "EUR", "GBP", "JPY", "CAD", "AUD"]
        self.merchant_categories = [
            "retail", "dining", "travel", "entertainment",
            "healthcare", "utilities", "financial", "other"
        ]
        self.transaction_types = [
            "purchase", "refund", "transfer", "withdrawal", "deposit", "payment"
        ]
        self.transaction_statuses = ["completed", "pending", "failed", "cancelled"]
        self.country_codes = ["US", "GB", "CA", "AU", "DE", "FR", "JP", "CN"]

        # Generate consistent users and merchants
        self.users = self._generate_users(100)
        self.merchants = self._generate_merchants(50)

    def _generate_users(self, count: int) -> List[Dict[str, Any]]:
        """Generate consistent user profiles"""
        users = []
        for i in range(count):
            user = {
                "user_id": f"USER_{i:05d}",
                "balance": float(random.uniform(1000, 50000))
            }
            users.append(user)
        return users

    def _generate_merchants(self, count: int) -> List[Dict[str, Any]]:
        """Generate consistent merchant profiles"""
        merchants = []
        for i in range(count):
            merchant = {
                "merchant_id": f"MERCH_{i:04d}",
                "merchant_name": self.fake.company(),
                "merchant_category": random.choice(self.merchant_categories)
            }
            merchants.append(merchant)
        return merchants

    def generate_normal_transaction(
        self,
        transaction_id: str,
        timestamp: datetime
    ) -> Dict[str, Any]:
        """Generate a normal transaction"""
        user = random.choice(self.users)
        merchant = random.choice(self.merchants)

        # Generate transaction amount (most are small)
        if random.random() < 0.8:
            amount = round(random.uniform(5, 500), 2)
        else:
            amount = round(random.uniform(500, 5000), 2)

        # Transaction type distribution
        type_weights = [0.7, 0.1, 0.1, 0.05, 0.03, 0.02]
        transaction_type = random.choices(self.transaction_types, type_weights)[0]

        # Adjust amount for refunds and withdrawals
        if transaction_type in ["refund", "withdrawal"]:
            amount = -abs(amount)
        else:
            amount = abs(amount)

        # Calculate balances
        balance_before = user["balance"]
        balance_after = balance_before + amount
        user["balance"] = balance_after

        # Status distribution (95% completed)
        status_weights = [0.95, 0.03, 0.01, 0.01]
        status = random.choices(self.transaction_statuses, status_weights)[0]

        return {
            "transaction_id": transaction_id,
            "user_id": user["user_id"],
            "amount": amount,
            "currency": random.choice(self.currencies),
            "transaction_timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
            "merchant_id": merchant["merchant_id"],
            "merchant_name": merchant["merchant_name"],
            "merchant_category": merchant["merchant_category"],
            "transaction_type": transaction_type,
            "transaction_status": status,
            "country_code": random.choice(self.country_codes),
            "balance_before": round(balance_before, 2),
            "balance_after": round(balance_after, 2)
        }

    def generate_high_amount_anomaly(
        self,
        transaction_id: str,
        timestamp: datetime
    ) -> Dict[str, Any]:
        """Generate transaction with unusually high amount"""
        transaction = self.generate_normal_transaction(transaction_id, timestamp)

        # High amount (> 10000)
        high_amount = round(random.uniform(10000, 50000), 2)

        balance_before = transaction["balance_before"]
        transaction["amount"] = high_amount
        transaction["balance_after"] = round(balance_before + high_amount, 2)

        return transaction

    def generate_high_frequency_anomaly(
        self,
        base_transaction_id: str,
        timestamp: datetime,
        count: int = 12
    ) -> List[Dict[str, Any]]:
        """Generate multiple transactions from same user in short time"""
        transactions = []
        user = random.choice(self.users)

        for i in range(count):
            txn_id = f"{base_transaction_id}_{i:02d}"
            txn_time = timestamp + timedelta(minutes=i * 10)

            transaction = self.generate_normal_transaction(txn_id, txn_time)
            transaction["user_id"] = user["user_id"]

            transactions.append(transaction)

        return transactions

    def generate_balance_inconsistency_anomaly(
        self,
        transaction_id: str,
        timestamp: datetime
    ) -> Dict[str, Any]:
        """Generate transaction with balance inconsistency"""
        transaction = self.generate_normal_transaction(transaction_id, timestamp)

        # Introduce balance error
        error_amount = round(random.uniform(10, 100), 2)
        transaction["balance_after"] += error_amount

        return transaction

    def generate_duplicate_transaction(
        self,
        transaction_id: str,
        timestamp: datetime
    ) -> List[Dict[str, Any]]:
        """Generate duplicate transaction within short time window"""
        transactions = []

        # First transaction
        txn1 = self.generate_normal_transaction(transaction_id, timestamp)
        transactions.append(txn1)

        # Duplicate with slight time difference (2 minutes)
        txn2 = txn1.copy()
        txn2["transaction_timestamp"] = (
            timestamp + timedelta(minutes=2)
        ).strftime("%Y-%m-%d %H:%M:%S")
        transactions.append(txn2)

        return transactions

    def generate_dataset(
        self,
        num_normal: int = 1000,
        num_high_amount: int = 50,
        num_high_frequency_users: int = 5,
        num_balance_inconsistency: int = 30,
        num_duplicate_sets: int = 10,
        start_date: datetime = None,
        days: int = 7
    ) -> List[Dict[str, Any]]:
        """Generate complete dataset with normal and anomalous transactions"""

        if start_date is None:
            start_date = datetime.now() - timedelta(days=days)

        all_transactions = []
        txn_counter = 0

        # Generate normal transactions
        print(f"Generating {num_normal} normal transactions...")
        for i in range(num_normal):
            txn_id = f"TXN_{txn_counter:08d}"
            txn_counter += 1

            # Random timestamp within date range
            random_seconds = random.randint(0, days * 24 * 60 * 60)
            timestamp = start_date + timedelta(seconds=random_seconds)

            transaction = self.generate_normal_transaction(txn_id, timestamp)
            all_transactions.append(transaction)

        # Generate high amount anomalies
        print(f"Generating {num_high_amount} high amount anomalies...")
        for i in range(num_high_amount):
            txn_id = f"TXN_{txn_counter:08d}"
            txn_counter += 1

            random_seconds = random.randint(0, days * 24 * 60 * 60)
            timestamp = start_date + timedelta(seconds=random_seconds)

            transaction = self.generate_high_amount_anomaly(txn_id, timestamp)
            all_transactions.append(transaction)

        # Generate high frequency anomalies
        print(f"Generating {num_high_frequency_users} high frequency anomaly patterns...")
        for i in range(num_high_frequency_users):
            txn_id = f"TXN_{txn_counter:08d}"
            txn_counter += 1

            random_seconds = random.randint(0, days * 24 * 60 * 60)
            timestamp = start_date + timedelta(seconds=random_seconds)

            transactions = self.generate_high_frequency_anomaly(txn_id, timestamp)
            all_transactions.extend(transactions)
            txn_counter += len(transactions)

        # Generate balance inconsistency anomalies
        print(f"Generating {num_balance_inconsistency} balance inconsistency anomalies...")
        for i in range(num_balance_inconsistency):
            txn_id = f"TXN_{txn_counter:08d}"
            txn_counter += 1

            random_seconds = random.randint(0, days * 24 * 60 * 60)
            timestamp = start_date + timedelta(seconds=random_seconds)

            transaction = self.generate_balance_inconsistency_anomaly(txn_id, timestamp)
            all_transactions.append(transaction)

        # Generate duplicate transaction anomalies
        print(f"Generating {num_duplicate_sets} duplicate transaction patterns...")
        for i in range(num_duplicate_sets):
            txn_id = f"TXN_{txn_counter:08d}"
            txn_counter += 1

            random_seconds = random.randint(0, days * 24 * 60 * 60)
            timestamp = start_date + timedelta(seconds=random_seconds)

            transactions = self.generate_duplicate_transaction(txn_id, timestamp)
            all_transactions.extend(transactions)
            txn_counter += len(transactions)

        # Sort by timestamp
        all_transactions.sort(key=lambda x: x["transaction_timestamp"])

        return all_transactions


def write_csv(transactions: List[Dict[str, Any]], output_path: Path):
    """Write transactions to CSV file"""
    if not transactions:
        print("No transactions to write!")
        return

    fieldnames = [
        "transaction_id", "user_id", "amount", "currency",
        "transaction_timestamp", "merchant_id", "merchant_name",
        "merchant_category", "transaction_type", "transaction_status",
        "country_code", "balance_before", "balance_after"
    ]

    with open(output_path, 'w', newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(transactions)

    print(f"\nGenerated {len(transactions)} transactions")
    print(f"Output file: {output_path}")
    print(f"File size: {output_path.stat().st_size / 1024:.2f} KB")


def main():
    parser = argparse.ArgumentParser(
        description="Generate test transaction data for pipeline"
    )
    parser.add_argument(
        "--output",
        type=str,
        default="data/raw/transactions_test.csv",
        help="Output CSV file path"
    )
    parser.add_argument(
        "--normal",
        type=int,
        default=1000,
        help="Number of normal transactions"
    )
    parser.add_argument(
        "--high-amount",
        type=int,
        default=50,
        help="Number of high amount anomalies"
    )
    parser.add_argument(
        "--high-frequency",
        type=int,
        default=5,
        help="Number of high frequency anomaly patterns"
    )
    parser.add_argument(
        "--balance-error",
        type=int,
        default=30,
        help="Number of balance inconsistency anomalies"
    )
    parser.add_argument(
        "--duplicates",
        type=int,
        default=10,
        help="Number of duplicate transaction patterns"
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Number of days of data to generate"
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducibility"
    )

    args = parser.parse_args()

    # Create output directory
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # Generate data
    print("=" * 60)
    print("Transaction Test Data Generator")
    print("=" * 60)
    print(f"Seed: {args.seed}")
    print(f"Date range: {args.days} days")
    print()

    generator = TransactionGenerator(seed=args.seed)
    transactions = generator.generate_dataset(
        num_normal=args.normal,
        num_high_amount=args.high_amount,
        num_high_frequency_users=args.high_frequency,
        num_balance_inconsistency=args.balance_error,
        num_duplicate_sets=args.duplicates,
        days=args.days
    )

    # Write to CSV
    write_csv(transactions, output_path)

    # Print statistics
    print("\n" + "=" * 60)
    print("Dataset Statistics")
    print("=" * 60)

    total = len(transactions)
    expected_anomalies = (
        args.high_amount +
        (args.high_frequency * 12) +
        args.balance_error +
        (args.duplicates * 2)
    )

    print(f"Total transactions: {total}")
    print(f"Normal transactions: {args.normal}")
    print(f"Expected anomalies: {expected_anomalies}")
    print(f"Anomaly rate: {expected_anomalies / total * 100:.2f}%")
    print()
    print("Anomaly breakdown:")
    print(f"  - High amount: {args.high_amount}")
    print(f"  - High frequency: {args.high_frequency * 12} transactions")
    print(f"  - Balance errors: {args.balance_error}")
    print(f"  - Duplicates: {args.duplicates * 2} transactions")
    print("=" * 60)


if __name__ == "__main__":
    main()

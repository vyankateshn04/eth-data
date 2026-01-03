import os
import sqlite3
import time
import math
from dotenv import load_dotenv
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

load_dotenv()

ALCHEMY_API_KEY = os.getenv('ALCHEMY_API_KEY')
RPC_URL = f"https://eth-mainnet.g.alchemy.com/v2/{ALCHEMY_API_KEY}"
BLOCK_NUMBER = "0x1700002"
DB_NAME = "block_0x1700002.db"
MAX_WORKERS = 8


def make_rpc_call(method, params=None, max_retries=3):
    for attempt in range(max_retries):
        try:
            response = requests.post(
                RPC_URL,
                json={
                    "jsonrpc": "2.0",
                    "method": method,
                    "params": params or [],
                    "id": 1
                },
                timeout=30
            )
            
            if response.status_code == 429:
                backoff = 2 ** (attempt + 1)
                print(f"Rate limited (HTTP 429), waiting {backoff}s...")
                time.sleep(backoff)
                continue
            
            response.raise_for_status()
            result = response.json()
            
            if "error" in result:
                print(f"RPC Error: {result['error']}")
                return None
            
            return result["result"]
        
        except requests.exceptions.RequestException as e:
            backoff = 2 ** (attempt + 1)
            print(f"Request failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(backoff)
    
    return None


def hex_to_int(hex_value):
    if hex_value is None or hex_value == "0x":
        return None
    return int(hex_value, 16)


def get_block_by_number(block_number):
    print(f"Fetching block {block_number}...")
    return make_rpc_call("eth_getBlockByNumber", [block_number, False])


def get_transaction_by_hash(tx_hash):
    return make_rpc_call("eth_getTransactionByHash", [tx_hash])


def fetch_transaction_receipt(tx_hash, max_retries=3):
    for attempt in range(max_retries):
        try:
            response = requests.post(
                RPC_URL,
                json={
                    "jsonrpc": "2.0",
                    "method": "eth_getTransactionReceipt",
                    "params": [tx_hash],
                    "id": 1
                },
                timeout=30
            )
            
            if response.status_code == 429:
                backoff = 2 ** (attempt + 2)
                time.sleep(backoff)
                continue
            
            response.raise_for_status()
            result = response.json()
            
            if "error" in result:
                return (tx_hash, None)
            
            receipt = result.get("result")
            if not receipt:
                return (tx_hash, None)
            
            gas_used = hex_to_int(receipt.get('gasUsed'))
            return (tx_hash, gas_used)
        
        except requests.exceptions.RequestException as e:
            if attempt < max_retries - 1:
                backoff = 2 ** (attempt + 1)
                time.sleep(backoff)
    
    return (tx_hash, None)


def create_database():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS transactions (
            tx_hash TEXT PRIMARY KEY,
            gas_limit INTEGER,
            gas_used INTEGER,
            max_fee_per_gas INTEGER,
            max_priority_fee_per_gas INTEGER,
            base_fee_per_gas INTEGER
        )
    ''')
    conn.commit()
    return conn


def insert_transactions(conn, transactions_data):
    cursor = conn.cursor()
    cursor.executemany(
        '''
        INSERT OR REPLACE INTO transactions 
        (tx_hash, gas_limit, gas_used, max_fee_per_gas, max_priority_fee_per_gas, base_fee_per_gas)
        VALUES (?, ?, ?, ?, ?, ?)
        ''',
        transactions_data
    )
    conn.commit()


def main():
    if not ALCHEMY_API_KEY:
        print("Error: ALCHEMY_API_KEY not found in .env file")
        return
    
    block = get_block_by_number(BLOCK_NUMBER)
    if not block:
        print("Error: Failed to fetch block")
        return
    
    base_fee_per_gas = hex_to_int(block.get('baseFeePerGas'))
    tx_hashes = block.get('transactions', [])
    
    if not tx_hashes:
        print("No transactions found in block")
        return
    
    print(f"Found {len(tx_hashes)} transactions in block")
    
    print("Fetching transaction details...")
    tx_data = {}
    for i, tx_hash in enumerate(tx_hashes, 1):
        if i % 25 == 0:
            print(f"  Fetched {i}/{len(tx_hashes)} transaction details...")
        
        tx = get_transaction_by_hash(tx_hash)
        if not tx:
            print(f"  Warning: Failed to fetch transaction {tx_hash}")
            continue
        
        tx_data[tx_hash] = {
            'gas_limit': hex_to_int(tx.get('gas')),
            'max_fee_per_gas': hex_to_int(tx.get('maxFeePerGas')),
            'max_priority_fee_per_gas': hex_to_int(tx.get('maxPriorityFeePerGas'))
        }
    
    print(f"Successfully fetched {len(tx_data)}/{len(tx_hashes)} transaction details")
    
    print(f"\nFetching {len(tx_data)} transaction receipts with {MAX_WORKERS} workers...")
    receipt_start_time = time.time()
    
    receipt_results = {}
    failed_receipts = []
    completed_count = 0
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_hash = {
            executor.submit(fetch_transaction_receipt, tx_hash): tx_hash 
            for tx_hash in tx_data.keys()
        }
        
        for future in as_completed(future_to_hash):
            tx_hash = future_to_hash[future]
            try:
                result = future.result()
                if result[1] is not None:
                    receipt_results[result[0]] = result[1]
                    completed_count += 1
                else:
                    failed_receipts.append(result[0])
                    print(f"  Failed to fetch receipt for {result[0]}")
            except Exception as e:
                failed_receipts.append(tx_hash)
                print(f"  Exception fetching receipt for {tx_hash}: {e}")
            
            if completed_count % 25 == 0:
                print(f"  Fetched {completed_count}/{len(tx_data)} receipts...")
    
    receipt_end_time = time.time()
    receipt_time = receipt_end_time - receipt_start_time
    
    print(f"\nReceipt fetching completed in {receipt_time:.2f} seconds")
    print(f"Successfully fetched {len(receipt_results)}/{len(tx_data)} receipts")
    
    if failed_receipts:
        print(f"Failed to fetch {len(failed_receipts)} receipts")
    
    transactions_data = []
    for tx_hash, receipt in receipt_results.items():
        if tx_hash in tx_data:
            tx = tx_data[tx_hash]
            transactions_data.append((
                tx_hash,
                tx['gas_limit'],
                receipt,
                tx['max_fee_per_gas'],
                tx['max_priority_fee_per_gas'],
                base_fee_per_gas
            ))
    
    conn = create_database()
    if transactions_data:
        insert_transactions(conn, transactions_data)
        print(f"\nTotal transactions processed: {len(transactions_data)}")
        print(f"Total transactions inserted: {len(transactions_data)}")
        print(f"Database path: {os.path.abspath(DB_NAME)}")
    else:
        print("\nNo transactions were successfully processed")
    
    conn.close()


if __name__ == "__main__":
    main()

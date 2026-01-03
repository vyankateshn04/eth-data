import os
import sqlite3
import time
from dotenv import load_dotenv
import requests

load_dotenv()

ALCHEMY_API_KEY = os.getenv('ALCHEMY_API_KEY')
RPC_URL = f"https://eth-mainnet.g.alchemy.com/v2/{ALCHEMY_API_KEY}"
BLOCK_NUMBER = "0x1700000"
DB_NAME = "block_0x1700000.db"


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
            response.raise_for_status()
            result = response.json()
            
            if "error" in result:
                print(f"RPC Error: {result['error']}")
                return None
            
            return result["result"]
        
        except requests.exceptions.RequestException as e:
            print(f"Request failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(2)
    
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


def get_transaction_receipt(tx_hash):
    return make_rpc_call("eth_getTransactionReceipt", [tx_hash])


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
    
    conn = create_database()
    transactions_data = []
    
    for i, tx_hash in enumerate(tx_hashes, 1):
        print(f"Processing transaction {i}/{len(tx_hashes)}: {tx_hash}")
        
        tx = get_transaction_by_hash(tx_hash)
        receipt = get_transaction_receipt(tx_hash)
        
        if not tx or not receipt:
            print(f"  Warning: Failed to fetch transaction or receipt data")
            continue
        
        gas_limit = hex_to_int(tx.get('gas'))
        gas_used = hex_to_int(receipt.get('gasUsed'))
        max_fee_per_gas = hex_to_int(tx.get('maxFeePerGas'))
        max_priority_fee_per_gas = hex_to_int(tx.get('maxPriorityFeePerGas'))
        
        transactions_data.append((
            tx_hash,
            gas_limit,
            gas_used,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            base_fee_per_gas
        ))
    
    if transactions_data:
        insert_transactions(conn, transactions_data)
        print(f"\nTotal transactions inserted: {len(transactions_data)}")
        print(f"Database path: {os.path.abspath(DB_NAME)}")
    else:
        print("\nNo transactions were successfully processed")
    
    conn.close()


if __name__ == "__main__":
    main()

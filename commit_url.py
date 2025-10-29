import bittensor as bt, os
wallet = bt.wallet(name=os.environ["WALLET"], hotkey=os.environ["HOTKEY_NAME"])
subtensor = bt.subtensor(network="finney")
public_url = f"https://{os.environ['BUCKET']}.{os.environ['ACCOUNT_ID']}.r2.dev/{os.environ['HOTKEY']}"
ok = subtensor.commit(wallet=wallet, netuid=123, data=public_url)
print("Committed:", ok, "URL:", public_url)

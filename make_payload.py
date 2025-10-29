import os, json, random
from config import CHALLENGES, OWNER_HPKE_PUBLIC_KEY_HEX
from generate_and_encrypt import generate_v2

HOTKEY = os.environ["HOTKEY"]
LOCK_SECONDS = int(os.environ.get("LOCK_SECONDS", "30"))

# Build one embedding per challenge with exact dims; values in [-1, 1]
embeddings = [
    [random.uniform(-1.0, 1.0) for _ in range(c["dim"])]
    for c in CHALLENGES
]

payload = generate_v2(
    hotkey=HOTKEY,
    lock_seconds=LOCK_SECONDS,
    owner_pk_hex=OWNER_HPKE_PUBLIC_KEY_HEX,
    payload_text=None,
    embeddings=embeddings,   # <-- critical: include embeddings
)

# Write to a file named exactly as the hotkey (no extension)
with open(HOTKEY, "w", encoding="utf-8") as f:
    json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)

print("Wrote:", HOTKEY)
print("Challenge dims:", [c["dim"] for c in CHALLENGES])
print("Generated dims:", [len(e) for e in embeddings])

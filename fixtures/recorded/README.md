# Recorded Public Fixtures

This directory is reserved for small, validated, read-only public captures from Kuru's Exchange Gateway created with:

```bash
sentinel capture --network testnet --market MON/USDC --duration 60s --out fixtures/recorded/mon-usdc-testnet.ndjson
```

Guidelines:
- Capture only public market-data channels (`l2Delta@f`, `l2Book@f@500`). Never record private account streams or credentials.
- Check redistribution terms before committing recorded `.ndjson` files to a public repository.
- Recorded `.ndjson` files are ignored by `.gitignore` by default so accidental large captures are never committed.
- This repository ships with verified offline synthetic fixtures in `fixtures/synthetic/` so the entire conformance suite runs without network access or credentials.

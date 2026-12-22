# Sample data

Generated CSVs land here and are git-ignored (regenerable, deterministic):

```bash
python -m insurance_lakehouse.cli generate --out data/sample --policies 500 --seed 42
```

All data is synthetic: invented IDs (`POL-000001`, `CUST-000001`), products,
regions and amounts. No real customers, no employer data.

from pathlib import Path

import pyarrow.csv as csv
import pyarrow.parquet as parquet



input_dir = Path("data/trips")
output_dir = Path("data/csv")
files = sorted(input_dir.glob("*.parquet"))

if not files:
    raise FileNotFoundError(f"No Parquet files found in {input_dir}")

output_dir.mkdir(parents=True, exist_ok=True)

for source in files:
    destination = output_dir / f"{source.stem}.csv"
    reader = parquet.ParquetFile(source)

    with csv.CSVWriter(str(destination), reader.schema_arrow) as writer:
        for batch in reader.iter_batches(batch_size=50_000):
            writer.write(batch)

    print(f"{destination.name}: {destination.stat().st_size / 1e9:.3f} GB")

total = sum(path.stat().st_size for path in output_dir.glob("*.csv"))
print(f"CSV total: {total / 1e9:.3f} GB")
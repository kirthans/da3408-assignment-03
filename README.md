# DA3408 Assignment 3: Spark vs. Ray Data

```bash
conda activate aiops
```

## Spark

```bash
# Master (UI on port 8080)
spark-class org.apache.spark.deploy.master.Master --host 127.0.0.1

# Two workers, run each in its own terminal
spark-class org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 -c 4 -m 4g
spark-class org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 -c 4 -m 4g

# Pipeline (application UI on port 4040 while running)
python spark_clean.py
```

## Ray

```bash
# Head node (dashboard on port 8265)
ray start --head --num-cpus=0 --temp-dir=$HOME/ray_tmp \
  --object-spilling-directory=$HOME/ray_spill --object-store-memory=1073741824

# Two workers
ray start --address=127.0.0.1:6379 --num-cpus=4 --object-store-memory=1073741824 \
  --object-spilling-directory=$HOME/ray_spill
ray start --address=127.0.0.1:6379 --num-cpus=4 --object-store-memory=1073741824 \
  --object-spilling-directory=$HOME/ray_spill

# Pipeline
python ray_clean.py

# Shut down
ray stop
```

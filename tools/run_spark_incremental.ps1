# Spark incremental parity + no-op tests (needs a JVM loopback socket: run in a normal terminal).
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:SPARK_LOCAL_IP = "127.0.0.1"
Set-Location (Split-Path $PSScriptRoot -Parent)
python -m pytest tests/spark -k "parity_customer or incremental" -p no:cacheprovider -W ignore -o addopts="" -v *> data\spark_inc_output.txt
"exit code: $LASTEXITCODE" | Add-Content data\spark_inc_output.txt

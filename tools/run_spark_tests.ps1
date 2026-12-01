# Spark tests need a JVM loopback socket, which sandboxed shells block - run this in a normal terminal.
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:SPARK_LOCAL_IP = "127.0.0.1"
Set-Location (Split-Path $PSScriptRoot -Parent)
python -m pytest tests/spark -x -q -p no:cacheprovider *> data\spark_test_output.txt
"exit code: $LASTEXITCODE" | Add-Content data\spark_test_output.txt

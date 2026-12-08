FROM public.ecr.aws/lambda/python:3.12

COPY requirements.txt ./
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt --target "${LAMBDA_TASK_ROOT}"
RUN python -c "import duckdb; c=duckdb.connect(); c.execute(\"SET extension_directory='/var/task/duckdb_extensions'; INSTALL httpfs;\")"

COPY src/ "${LAMBDA_TASK_ROOT}/src/"

CMD ["src.orchestrator.handler.handler"]

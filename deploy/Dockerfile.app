FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[kafka,parquet,live]"
COPY deploy/demo.sh /usr/local/bin/demo.sh
RUN chmod +x /usr/local/bin/demo.sh \
 && useradd --uid 10001 --no-create-home app && install -d -o app -g app /app/out
USER app
CMD ["demo.sh"]

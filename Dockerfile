FROM prefecthq/prefect:3.7.6-python3.12
RUN pip install --no-cache-dir requests psycopg2-binary
WORKDIR /app
COPY flows/ flows/
COPY carteira.csv deploy.py ./

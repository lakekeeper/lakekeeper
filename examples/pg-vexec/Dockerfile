FROM python:3.12-slim

RUN pip install --no-cache-dir \
        "jupyterlab>=4,<5" "ipykernel>=6,<7" "tornado<6.5" \
        "pyiceberg[pyarrow]==0.12.0" "psycopg[binary]>=3.2,<4" \
    && useradd --create-home demo

USER demo
COPY --chown=demo:demo notebooks/PostgreSQL.ipynb /home/demo/notebooks/
WORKDIR /home/demo/notebooks
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--no-browser", "--IdentityProvider.token="]

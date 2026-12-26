FROM python:3.12-slim AS provider
RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "requests>=2.32,<3"
WORKDIR /app
COPY identities.py ./
USER 999:999
CMD ["python", "-u", "identities.py"]

FROM provider AS jupyter
USER root
RUN pip install --no-cache-dir \
        "jupyterlab>=4,<5" "ipykernel>=6,<7" "tornado<6.5" \
        "pyiceberg[pyarrow]==0.12.0" \
    && useradd --create-home demo
COPY --chown=demo:demo notebook/ /home/demo/notebooks/
USER demo
WORKDIR /home/demo/notebooks
ENV PYTHONPATH=/app
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--no-browser", "--IdentityProvider.token="]


FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

# ============================================================
# PAYTANJA - IMAGE SPARK PERSONNALISEE
# ============================================================

LABEL org.opencontainers.image.title="PayTanja Spark"

LABEL org.opencontainers.image.description="Spark Structured Streaming with Pandas and PyArrow"

LABEL org.opencontainers.image.version="3.5.5-v1"


# Installation des dependances avec les droits root

USER root


# Configuration Python

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1


# Installation des dependances Python

COPY requirements.txt /tmp/paytanja-requirements.txt

RUN python3 -m pip install \
    --no-cache-dir \
    -r /tmp/paytanja-requirements.txt \
    && python3 -m pip check \
    && rm -f /tmp/paytanja-requirements.txt


# Verification des bibliotheques

RUN python3 -c "import numpy, pandas, pyarrow; print('NumPy:', numpy.__version__); print('Pandas:', pandas.__version__); print('PyArrow:', pyarrow.__version__)"


# Retour a l'utilisateur Spark non privilegie

USER 185

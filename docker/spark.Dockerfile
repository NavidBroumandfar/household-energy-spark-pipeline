FROM spark:4.1.2-scala2.13-java17-python3-ubuntu

USER root

ARG POSTGRES_JDBC_VERSION
ARG POSTGRES_JDBC_SHA256

ADD --checksum=sha256:${POSTGRES_JDBC_SHA256} \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar \
    /opt/spark/jars/postgresql.jar

RUN chmod 0644 /opt/spark/jars/postgresql.jar \
    && python3 -m pip install --no-cache-dir pytest==9.1.1 \
    && test -s /opt/spark/jars/postgresql.jar

WORKDIR /opt/pipeline
COPY --chown=185:185 src ./src
COPY --chown=185:185 tests ./tests

ENV PYTHONPATH=/opt/pipeline/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER 185:185

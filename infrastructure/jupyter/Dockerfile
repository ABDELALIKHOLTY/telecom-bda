FROM eclipse-temurin:8-jre-jammy AS java8
FROM python:3.7-slim-bullseye

COPY --from=java8 /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

RUN pip install --no-cache-dir \
    pyspark==3.0.0 \
    notebook==6.5.6 \
    pandas==1.3.5 \
    numpy==1.21.6 \
    matplotlib==3.5.3 \
    seaborn==0.12.2 \
    scikit-learn==1.0.2

WORKDIR /workspace/notebooks
EXPOSE 8888
CMD ["sh", "-c", "jupyter notebook --ip=0.0.0.0 --port=8888 --no-browser --allow-root --NotebookApp.token=${JUPYTER_TOKEN}"]

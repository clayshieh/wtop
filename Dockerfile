FROM nvidia/cuda:12.4.1-base-ubuntu22.04

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -s /usr/sbin/nologin wtop

RUN pip3 install "websockets<11"

WORKDIR /app
COPY server.py index.html logo.svg /app/
COPY lib /app/lib/
RUN chown -R wtop /app

USER wtop

EXPOSE 8080
ENV PORT=8080

CMD ["python3", "server.py"]

FROM python:3.12-slim
WORKDIR /app
COPY common/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# 격리 노드 교체의 EC2 인스턴스 종료에만 쓴다 (node_return.py, NODE_REPLACE_ENABLED=on일 때만 불러옴, GPU-341)
COPY relocator/requirements.txt relocator-requirements.txt
RUN pip install --no-cache-dir -r relocator-requirements.txt
COPY common/*.py .
COPY relocator/*.py ./relocator/
ENV PYTHONPATH=/app
USER 65532
CMD ["python", "relocator/relocator.py"]

FROM python:3.10.0-slim
WORKDIR /storage
COPY requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY storage.py storage.py
CMD ["python3", "-u", "storage.py"]

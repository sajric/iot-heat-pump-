FROM python:3.10.0-slim
WORKDIR /commander
COPY requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY commander.py commander.py
CMD ["python3", "-u", "commander.py"]

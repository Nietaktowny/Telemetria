FROM python:3.12-slim

WORKDIR /simulator

COPY requirements.txt .
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /simulator/logs

CMD ["python", "-m", "simulator",  "--devices", "100", "--delay", "60", "--health-info-counter", "10", "--hal-url", "http://hal:8000"]
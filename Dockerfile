FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY daycrew.html daycrew-192.png daycrew-512.png ./
COPY main.py task_ops.py bounty_ops.py ready_bid_qa.py ops_supervisor.py office.py control_plane.py watchdog.py ./
COPY tests/test_ops_supervisor.py ./test_ops_supervisor.py
RUN python -m py_compile main.py task_ops.py bounty_ops.py ready_bid_qa.py ops_supervisor.py office.py control_plane.py watchdog.py test_ops_supervisor.py
RUN python -m unittest -v test_ops_supervisor
RUN mkdir -p /data
ENV PORT=8080
EXPOSE 8080
CMD ["sh","-c","uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080}"]

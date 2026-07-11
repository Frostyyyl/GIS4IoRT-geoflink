FROM python:3.12-slim

# Prevent Python from buffering stdout/stderr
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install Python dependencies
RUN pip install --no-cache-dir \
    kafka-python \
    requests

# Copy the application
COPY robot_manager.py /app/robot_manager.py

# Run the application
CMD ["python3", "/app/robot_manager.py"]
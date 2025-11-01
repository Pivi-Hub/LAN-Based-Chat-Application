# Use an official lightweight Python image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Copy all project files
COPY . .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Expose Railway port
EXPOSE 8000

# Define environment variable for Railway
ENV PORT=8000

# Command to run your app
CMD ["python", "server.py"]

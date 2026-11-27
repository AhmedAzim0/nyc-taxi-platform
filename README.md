Run Order to Bring Up the Entire Project
Start core ingestion & storage (auto-registers connector & Hive tables):

DOS
docker compose up -d --build
Start your producer in a separate terminal:

DOS
"C:\Users\HP\AppData\Local\Python\pythoncore-3.15-64\python.exe" "C:\Users\HP\Documents\nyc-taxi-platform-project\producer\producer.py"
Run the Spark batch aggregation (analytics profile):

DOS
docker compose --profile analytics up -d spark spark-worker
docker compose --profile analytics run --rm spark-job
Launch FastAPI & Dash (apps profile) and open http://localhost:3000:

DOS
docker compose --profile apps up -d --build api dashboard
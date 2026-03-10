import uuid, random, os
from fastapi import FastAPI, UploadFile, File
from sqlalchemy import create_engine, Column, String, Boolean
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from kafka import KafkaProducer
import json

# DB Setup - Uses 'db' if in Docker, 'localhost' if running manually
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_URL = f"postgresql://user:pass@{DB_HOST}:5432/plant_db"

engine = create_engine(DB_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class DiseasePrediction(Base):
    __tablename__ = "disease_prediction"
    id = Column(String, primary_key=True)
    image_path = Column(String)
    prediction_detail = Column(String)
    healthy = Column(Boolean)

Base.metadata.create_all(bind=engine)

# Kafka Setup - Uses 'kafka' if in Docker, 'localhost' if running manually
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

app = FastAPI()
@app.post("/detect")
async def detect_disease(file: UploadFile = File(...)):
    file_id = str(uuid.uuid4())
    if not os.path.exists("uploads"):
        os.makedirs("uploads")
    file_path = f"uploads/{file_id}_{file.filename}"
    
    # Store image file within docker
    content = await file.read()
    with open(file_path, "wb") as buffer:
        buffer.write(content)

    # Simulated MobileNet Logic:
    # We "classify" based on file size (even bytes = healthy, odd = diseased)
    # This mimics a model returning a specific class based on input features.
    is_healthy = len(content) % 2 == 0
    model_name = "MobileNetV2"
    detail = "Healthy - No disease detected" if is_healthy else "Diseased - Leaf Rust detected"

    # Store Mock result in DB
    db = SessionLocal()
    record = DiseasePrediction(
        id=file_id, 
        image_path=file_path, 
        prediction_detail=f"[{model_name}] {detail}", 
        healthy=is_healthy
    )
    db.add(record)
    db.commit()

    # Produce Event
    event = {
        "pred_id": file_id, 
        "healthy": "yes" if is_healthy else "no",
        "model": model_name
    }
    producer.send('disease.events', event)
    producer.flush() # Force send to ensure it hits Kafka immediately
    
    return {"status": "processed", "id": file_id, "model": model_name, "result": detail}
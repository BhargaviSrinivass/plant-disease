import uuid, os, io
import numpy as np
from fastapi import FastAPI, UploadFile, File
from sqlalchemy import create_engine, Column, String, Boolean
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from kafka import KafkaProducer
import json
import tensorflow as tf
from PIL import Image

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
model = tf.keras.applications.MobileNetV2(weights='imagenet')

def preprocess_image(image_bytes):
    img = Image.open(io.BytesIO(image_bytes)).convert('RGB')
    img = img.resize((224, 224)) # MobileNet default size
    img_array = tf.keras.preprocessing.image.img_to_array(img)
    img_array = np.expand_dims(img_array, axis=0)
    return tf.keras.applications.mobilenet_v2.preprocess_input(img_array)

@app.post("/detect")
async def detect_disease(file: UploadFile = File(...)):
    file_id = str(uuid.uuid4())
    
    # NEW: Ensure the uploads directory exists inside the container
    if not os.path.exists("uploads"):
        os.makedirs("uploads")
        
    content = await file.read()
    file_path = f"uploads/{file_id}_{file.filename}"
    
    # This will now work without the FileNotFoundError
    with open(file_path, "wb") as f:
        f.write(content)

    # 2. Real MobileNet Inference (Non-Static)
    processed_img = preprocess_image(content)
    predictions = model.predict(processed_img)
    decoded = tf.keras.applications.mobilenet_v2.decode_predictions(predictions, top=1)[0][0]
    
    label = decoded[1] # The name of the detected object
    confidence = float(decoded[2])
    
    # We define "Healthy" as anything that isn't a known disease label
    # In a real plant app, you'd check for specific disease keywords
    is_healthy = "leaf" in label.lower() 
    detail = f"Detected: {label} ({confidence:.2%} confidence)"

    # 3. Store Mock result in DB
    db = SessionLocal()
    record = DiseasePrediction(id=file_id, image_path=file_path, prediction_detail=detail, healthy=is_healthy)
    db.add(record)
    db.commit()

    # Produce Event
    event = {"pred_id": file_id, "healthy": "yes" if is_healthy else "no", "detail": detail}
    producer.send('disease.events', event)
    producer.flush()
    
    return {"status": "processed", "id": file_id, "detection": detail}
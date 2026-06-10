"""
api_ingesta.py
===============
API REST FastAPI que recibe, valida y persiste lecturas de telemetría
provenientes del Bridge MQTT (mqtt_bridge.py).

Almacena en SQLite y expone Swagger en /docs.
"""

from datetime import datetime

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import sqlalchemy as sa
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, declarative_base

# ---------------------------------------------------------------------------
# Configuración de la base de datos
# ---------------------------------------------------------------------------
DB_URL = "sqlite:///telemetria.db"
engine = create_engine(DB_URL, echo=False, connect_args={"check_same_thread": False})
Base = declarative_base()


# ---------------------------------------------------------------------------
# Modelo SQLAlchemy
# ---------------------------------------------------------------------------
class LecturaDB(Base):
    __tablename__ = "lecturas"

    id = sa.Column(sa.Integer, primary_key=True, autoincrement=True)
    camara_id = sa.Column(sa.String(10), nullable=False)
    valor = sa.Column(sa.Float, nullable=False)
    timestamp = sa.Column(sa.Float, nullable=False)
    creado_en = sa.Column(sa.DateTime, default=datetime.utcnow)


Base.metadata.create_all(bind=engine)

# ---------------------------------------------------------------------------
# Esquemas Pydantic para la API
# ---------------------------------------------------------------------------
class LecturaIn(BaseModel):
    valor: float = Field(..., ge=-50.0, le=100.0)
    camara_id: str = Field(..., min_length=1, max_length=10)


class LecturaOut(BaseModel):
    id: int
    camara_id: str
    valor: float
    timestamp: float
    creado_en: datetime

    model_config = {"from_attributes": True}


# ---------------------------------------------------------------------------
# Aplicación FastAPI
# ---------------------------------------------------------------------------
app = FastAPI(
    title="SMAT — API de Ingesta de Telemetría",
    description="Recibe lecturas validadas desde el Bridge MQTT y las persiste en SQLite.",
    version="1.0.0",
)


@app.get("/")
def root():
    return {"servicio": "SMAT Ingesta de Telemetría", "status": "online"}


@app.post("/lecturas/", response_model=LecturaOut, status_code=201)
def crear_lectura(lectura: LecturaIn):
    import time
    record = LecturaDB(
        camara_id=lectura.camara_id,
        valor=lectura.valor,
        timestamp=time.time(),
    )
    with Session(engine) as session:
        session.add(record)
        session.commit()
        session.refresh(record)
        return record


@app.get("/lecturas/", response_model=list[LecturaOut])
def listar_lecturas(skip: int = 0, limit: int = 100):
    with Session(engine) as session:
        stmt = sa.select(LecturaDB).order_by(LecturaDB.id.desc()).offset(skip).limit(limit)
        return list(session.scalars(stmt))


@app.get("/lecturas/{lectura_id}", response_model=LecturaOut)
def obtener_lectura(lectura_id: int):
    with Session(engine) as session:
        record = session.get(LecturaDB, lectura_id)
    if record is None:
        raise HTTPException(status_code=404, detail="Lectura no encontrada")
    return record

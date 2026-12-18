from datetime import datetime
from sqlalchemy import create_engine, Column, Integer, String, Float, Boolean, DateTime, Text
from sqlalchemy.orm import declarative_base, sessionmaker

SQLALCHEMY_DATABASE_URL = "sqlite:///./emergencias.db"

engine = create_engine(
    SQLALCHEMY_DATABASE_URL, connect_args={"check_same_thread": False}
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# --- TABLAS DE LA BASE DE DATOS ---
class SanitarioDB(Base):
    __tablename__ = "sanitarios"

    id = Column(String, primary_key=True, index=True)
    nombre = Column(String, nullable=False)
    especialidad = Column(String, nullable=False)
    latitud = Column(Float, nullable=False)
    longitud = Column(Float, nullable=False)
    disponible = Column(Boolean, default=True)

class AlertaDB(Base):
    __tablename__ = "alertas"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    paciente_id = Column(String, nullable=False)
    nombre_paciente = Column(String, nullable=False)
    es_tercero = Column(Boolean, default=False) # <-- NUEVO: True si avisa un testigo
    latitud = Column(Float, nullable=False)
    longitud = Column(Float, nullable=False)
    sintomas_texto = Column(Text)
    antecedentes = Column(Text)
    sanitario_asignado_id = Column(String)
    distancia_km = Column(Float)
    resumen_ia = Column(Text, default="Generando informe clínico...")
    estado = Column(String, default="activa")
    fecha_creacion = Column(DateTime, default=datetime.utcnow)

def init_db():
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    if db.query(SanitarioDB).count() == 0:
        sanitarios_iniciales = [
            SanitarioDB(
                id="SAN-01",
                nombre="Dra. Laura Gómez",
                especialidad="Medicina de Urgencias",
                latitud=40.1095,
                longitud=-3.3870,
                disponible=True
            ),
            SanitarioDB(
                id="SAN-02",
                nombre="Carlos Ruiz (Enfermero)",
                especialidad="Enfermería Extrahospitalaria",
                latitud=40.0305,
                longitud=-3.6040,
                disponible=True
            )
        ]
        db.add_all(sanitarios_iniciales)
        db.commit()
    db.close()

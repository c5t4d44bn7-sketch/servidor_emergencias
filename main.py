import os
import math
import json
from pathlib import Path
from typing import Dict, Optional
from fastapi import FastAPI, BackgroundTasks, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from openai import AsyncOpenAI
from dotenv import load_dotenv
from sqlalchemy.orm import Session
from database import SessionLocal, SanitarioDB, AlertaDB, init_db

# 1. Configuración inicial
env_path = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

clave_api = os.getenv("NVIDIA_API_KEY")
url_nvidia = "https://" + "integrate.api." + "nvidia.com" + "/v1"

client_ia = AsyncOpenAI(base_url=url_nvidia, api_key=clave_api)

app = FastAPI(title="API Central de Emergencias Médicas", version="2.1.0")
init_db()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# --- GESTOR WEBSOCKET ---
class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, sanitario_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[sanitario_id] = websocket

    def disconnect(self, sanitario_id: str):
        if sanitario_id in self.active_connections:
            del self.active_connections[sanitario_id]

    async def enviar_a_sanitario(self, sanitario_id: str, mensaje: dict):
        websocket = self.active_connections.get(sanitario_id)
        if websocket:
            await websocket.send_text(json.dumps(mensaje, ensure_ascii=False))
            return True
        return False

manager = ConnectionManager()

# --- MODELOS PYDANTIC ---
class Ubicacion(BaseModel):
    latitud: float
    longitud: float

class AlertaEmergencia(BaseModel):
    paciente_id: str
    nombre_paciente: str
    es_tercero: bool = False  # True = avisa un testigo/acompañante; False = avisa el propio afectado
    ubicacion: Ubicacion
    sintomas_texto: Optional[str] = "No especificados"
    antecedentes: Optional[str] = "Ninguno conocido"

# --- FUNCIONES AUXILIARES ---
def calcular_distancia_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radio_tierra = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat / 2) ** 2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2)
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return round(radio_tierra * c, 2)

async def procesar_ia_y_actualizar_ws(alerta_id: int, sanitario_id: str, datos: AlertaEmergencia, antecedentes_reales: str):
    """Consulta Nemotron 3 Ultra adaptando el triaje según si avisa el paciente o un testigo."""
    if datos.es_tercero:
        contexto_origen = (
            "ALERTA ACTIVADA POR UN TESTIGO / ACOMPAÑANTE (la víctima NO es el titular del teléfono). "
            "No existen antecedentes médicos previos confirmados."
        )
        instruccion_extra = "Incluye una 4ª viñeta con una instrucción breve que el testigo pueda aplicar mientras llegas."
    else:
        contexto_origen = (
            f"ALERTA ACTIVADA POR EL PROPIO PACIENTE ({datos.nombre_paciente}). "
            f"Antecedentes médicos verificados: {antecedentes_reales}"
        )
        instruccion_extra = "Ten en cuenta sus antecedentes médicos para alertar de posibles riesgos."

    prompt_sistema = (
        "Eres un asistente de triaje médico de emergencias en España. "
        "Genera un resumen ultra-breve para el sanitario que acude al aviso. "
        "Incluye: 1) Posible cuadro clínico, 2) Nivel de prioridad estimado, 3) Acción inmediata recomendada al llegar. "
        f"{instruccion_extra} Sé directo, técnico y conciso."
    )

    mensaje_usuario = f"{contexto_origen}\nSíntomas reportados: {datos.sintomas_texto}"

    try:
        respuesta = await client_ia.chat.completions.create(
            model="nvidia/nemotron-3-ultra-550b-a55b",
            messages=[
                {"role": "system", "content": prompt_sistema},
                {"role": "user", "content": mensaje_usuario}
            ],
            temperature=0.3,
            max_tokens=350
        )
        resumen_ia = respuesta.choices[0].message.content
    except Exception as e:
        resumen_ia = f"Error al generar triaje IA ({str(e)})."

    db = SessionLocal()
    alerta_db = db.query(AlertaDB).filter(AlertaDB.id == alerta_id).first()
    if alerta_db:
        alerta_db.resumen_ia = resumen_ia
        db.commit()
    db.close()

    await manager.enviar_a_sanitario(sanitario_id, {
        "tipo": "INFORME_IA",
        "alerta_id": alerta_id,
        "resumen_ia": resumen_ia
    })

# --- ENDPOINTS ---
@app.websocket("/ws/sanitario/{sanitario_id}")
async def websocket_sanitario(websocket: WebSocket, sanitario_id: str):
    await manager.connect(sanitario_id, websocket)
    try:
        while True:
            data = await websocket.receive_text()
            payload = json.loads(data)
            if payload.get("tipo") == "ACTUALIZAR_GPS":
                db = SessionLocal()
                san = db.query(SanitarioDB).filter(SanitarioDB.id == sanitario_id).first()
                if san:
                    san.latitud = payload["latitud"]
                    san.longitud = payload["longitud"]
                    db.commit()
                db.close()
    except WebSocketDisconnect:
        manager.disconnect(sanitario_id)

@app.post("/api/v1/emergencia")
async def crear_alerta_emergencia(
    alerta: AlertaEmergencia,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    disponibles = db.query(SanitarioDB).filter(SanitarioDB.disponible == True).all()
    if not disponibles:
        raise HTTPException(status_code=503, detail="No hay sanitarios disponibles.")

    sanitario_cercano = min(
        disponibles,
        key=lambda s: calcular_distancia_km(
            alerta.ubicacion.latitud, alerta.ubicacion.longitud, s.latitud, s.longitud
        )
    )
    distancia = calcular_distancia_km(
        alerta.ubicacion.latitud, alerta.ubicacion.longitud,
        sanitario_cercano.latitud, sanitario_cercano.longitud
    )

    # Si avisa un tercero, bloqueamos los antecedentes del dueño del teléfono por seguridad clínica
    if alerta.es_tercero:
        nombre_mostrar = f"Víctima desconocida (Aviso de: {alerta.nombre_paciente})"
        antecedentes_seguros = "No disponibles (aviso dado por un tercero)"
    else:
        nombre_mostrar = alerta.nombre_paciente
        antecedentes_seguros = alerta.antecedentes or "Ninguno conocido"

    nueva_alerta = AlertaDB(
        paciente_id=alerta.paciente_id,
        nombre_paciente=nombre_mostrar,
        es_tercero=alerta.es_tercero,
        latitud=alerta.ubicacion.latitud,
        longitud=alerta.ubicacion.longitud,
        sintomas_texto=alerta.sintomas_texto,
        antecedentes=antecedentes_seguros,
        sanitario_asignado_id=sanitario_cercano.id,
        distancia_km=distancia
    )
    db.add(nueva_alerta)
    db.commit()
    db.refresh(nueva_alerta)

    notificado_ws = await manager.enviar_a_sanitario(sanitario_cercano.id, {
        "tipo": "NUEVA_EMERGENCIA",
        "alerta_id": nueva_alerta.id,
        "es_tercero": alerta.es_tercero,
        "paciente": nombre_mostrar,
        "distancia_km": distancia,
        "latitud": alerta.ubicacion.latitud,
        "longitud": alerta.ubicacion.longitud,
        "sintomas": alerta.sintomas_texto
    })

    background_tasks.add_task(
        procesar_ia_y_actualizar_ws,
        nueva_alerta.id,
        sanitario_cercano.id,
        alerta,
        antecedentes_seguros
    )

    return {
        "estado": "alerta_activada",
        "alerta_id": nueva_alerta.id,
        "es_tercero": alerta.es_tercero,
        "sanitario_asignado": sanitario_cercano.nombre,
        "distancia_km": distancia,
        "notificado_tiempo_real": notificado_ws
    }

@app.get("/api/v1/alertas")
def listar_historial_alertas(db: Session = Depends(get_db)):
    return db.query(AlertaDB).order_by(AlertaDB.id.desc()).all()

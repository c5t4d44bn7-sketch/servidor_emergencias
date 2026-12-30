import os
import math
import json
import uuid
import hashlib
import secrets
from pathlib import Path
from typing import Dict, Optional
from fastapi import FastAPI, BackgroundTasks, HTTPException, WebSocket, WebSocketDisconnect, Depends, UploadFile, File
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel
from openai import AsyncOpenAI
from dotenv import load_dotenv
from sqlalchemy.orm import Session
from database import SessionLocal, SanitarioDB, AlertaDB, PerfilMedicoDB, InformeMedicoDB, init_db

# 1. Configuración inicial
env_path = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

clave_api = os.getenv("NVIDIA_API_KEY")
url_nvidia = "https://" + "integrate.api." + "nvidia.com" + "/v1"

client_ia = AsyncOpenAI(base_url=url_nvidia, api_key=clave_api)

# Carpeta para almacenar los informes médicos en PDF
UPLOAD_DIR = Path(__file__).resolve().parent / "uploads" / "informes"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="API Central de Emergencias Médicas", version="2.2.0")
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

class PerfilMedicoIn(BaseModel):
    paciente_id: str
    nombre_completo: str
    grupo_sanguineo: str
    alergias: Optional[str] = ""
    medicacion: Optional[str] = ""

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

# --- ENDPOINTS WEBSOCKET Y EMERGENCIAS ---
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
        db = SessionLocal()
        san = db.query(SanitarioDB).filter(SanitarioDB.id == sanitario_id).first()
        if san:
            san.disponible = False
            db.commit()
        db.close()

@app.post("/api/v1/emergencia")
async def crear_alerta_emergencia(
    alerta: AlertaEmergencia,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    # Solo tomamos los sanitarios que tienen WebSocket activo AHORA MISMO
    ids_conectados = list(manager.active_connections.keys())
    
    disponibles = (
        db.query(SanitarioDB)
        .filter(SanitarioDB.disponible == True, SanitarioDB.id.in_(ids_conectados))
        .all()
    )
    
    if not disponibles:
        raise HTTPException(
            status_code=503,
            detail="No hay sanitarios conectados y en guardia en este momento."
        )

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

    informes_adjuntos = []

    # Si avisa un tercero, bloqueamos los antecedentes e informes del dueño del teléfono por seguridad clínica
    if alerta.es_tercero:
        nombre_mostrar = f"Víctima desconocida (Aviso de: {alerta.nombre_paciente})"
        antecedentes_seguros = "No disponibles (aviso dado por un tercero)"
    else:
        perfil_db = db.query(PerfilMedicoDB).filter(PerfilMedicoDB.paciente_id == alerta.paciente_id).first()
        if perfil_db:
            nombre_mostrar = perfil_db.nombre_completo
            antecedentes_seguros = (
                f"Grupo sanguíneo: {perfil_db.grupo_sanguineo} | "
                f"Alergias: {perfil_db.alergias or 'Ninguna'} | "
                f"Medicación: {perfil_db.medicacion or 'Ninguna'}"
            )
            if alerta.antecedentes and alerta.antecedentes != "Ninguno conocido":
                antecedentes_seguros += f" | Otros: {alerta.antecedentes}"

            # Recuperamos los informes PDF del paciente
            informes_db = db.query(InformeMedicoDB).filter(InformeMedicoDB.paciente_id == alerta.paciente_id).all()
            informes_adjuntos = [
                {"id": inf.id, "nombre_archivo": inf.nombre_archivo}
                for inf in informes_db
            ]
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
        "paciente_id": alerta.paciente_id,
        "es_tercero": alerta.es_tercero,
        "paciente": nombre_mostrar,
        "antecedentes": antecedentes_seguros,
        "informes_pdf": informes_adjuntos,  # <-- Lista de PDFs disponibles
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

# --- ENDPOINTS PERFIL MÉDICO E INFORMES PDF ---
@app.post("/api/v1/perfil-medico")
def guardar_perfil_medico(datos: PerfilMedicoIn, db: Session = Depends(get_db)):
    perfil = db.query(PerfilMedicoDB).filter(PerfilMedicoDB.paciente_id == datos.paciente_id).first()

    if perfil:
        perfil.nombre_completo = datos.nombre_completo
        perfil.grupo_sanguineo = datos.grupo_sanguineo
        perfil.alergias = datos.alergias
        perfil.medicacion = datos.medicacion
    else:
        perfil = PerfilMedicoDB(
            paciente_id=datos.paciente_id,
            nombre_completo=datos.nombre_completo,
            grupo_sanguineo=datos.grupo_sanguineo,
            alergias=datos.alergias,
            medicacion=datos.medicacion
        )
        db.add(perfil)

    db.commit()
    db.refresh(perfil)
    return {"estado": "ok", "mensaje": "Perfil médico guardado correctamente"}


@app.get("/api/v1/perfil-medico/{paciente_id}")
def obtener_perfil_medico(paciente_id: str, db: Session = Depends(get_db)):
    perfil = db.query(PerfilMedicoDB).filter(PerfilMedicoDB.paciente_id == paciente_id).first()
    informes = (
        db.query(InformeMedicoDB)
        .filter(InformeMedicoDB.paciente_id == paciente_id)
        .order_by(InformeMedicoDB.id.desc())
        .all()
    )
    return {
        "perfil": {
            "paciente_id": perfil.paciente_id,
            "nombre_completo": perfil.nombre_completo,
            "grupo_sanguineo": perfil.grupo_sanguineo,
            "alergias": perfil.alergias,
            "medicacion": perfil.medicacion,
            "fecha_actualizacion": perfil.fecha_actualizacion.isoformat() if perfil.fecha_actualizacion else None
        } if perfil else None,
        "informes": [
            {
                "id": inf.id,
                "nombre_archivo": inf.nombre_archivo,
                "fecha_subida": inf.fecha_subida.strftime("%Y-%m-%d %H:%M") if inf.fecha_subida else ""
            }
            for inf in informes
        ]
    }


@app.post("/api/v1/perfil-medico/{paciente_id}/informes")
async def subir_informe_pdf(
    paciente_id: str,
    archivo: UploadFile = File(...),
    db: Session = Depends(get_db)
):
    es_pdf_mime = archivo.content_type == "application/pdf"
    es_pdf_nombre = archivo.filename and archivo.filename.lower().endswith(".pdf")

    if not (es_pdf_mime or es_pdf_nombre):
        raise HTTPException(status_code=400, detail="Solo se permiten archivos en formato PDF.")
    if archivo.content_type != "application/pdf":
        raise HTTPException(status_code=400, detail="Solo se permiten archivos en formato PDF.")

    # Si el paciente aún no ha guardado su perfil base, creamos uno mínimo para mantener la clave foránea
    perfil = db.query(PerfilMedicoDB).filter(PerfilMedicoDB.paciente_id == paciente_id).first()
    if not perfil:
        perfil = PerfilMedicoDB(
            paciente_id=paciente_id,
            nombre_completo="Paciente",
            grupo_sanguineo="Desconocido"
        )
        db.add(perfil)
        db.commit()

    nombre_seguro = f"{paciente_id}{uuid.uuid4().hex}{archivo.filename}"
    ruta_destino = UPLOAD_DIR / nombre_seguro
    contenido = await archivo.read()
    with open(ruta_destino, "wb") as f:
        f.write(contenido)

    nuevo_informe = InformeMedicoDB(
        paciente_id=paciente_id,
        nombre_archivo=archivo.filename,
        ruta_archivo=str(ruta_destino)
    )
    db.add(nuevo_informe)
    db.commit()
    db.refresh(nuevo_informe)
    return {
        "id": nuevo_informe.id,
        "nombre_archivo": nuevo_informe.nombre_archivo,
        "fecha_subida": nuevo_informe.fecha_subida.strftime("%Y-%m-%d %H:%M")
    }


@app.get("/api/v1/informes/{informe_id}/descargar")
def descargar_informe_pdf(informe_id: int, db: Session = Depends(get_db)):
    informe = db.query(InformeMedicoDB).filter(InformeMedicoDB.id == informe_id).first()
    if not informe or not os.path.exists(informe.ruta_archivo):
        raise HTTPException(status_code=404, detail="Informe PDF no encontrado.")
    return FileResponse(
        path=informe.ruta_archivo,
        media_type="application/pdf",
        filename=informe.nombre_archivo
    )


@app.delete("/api/v1/informes/{informe_id}")
def eliminar_informe_pdf(informe_id: int, db: Session = Depends(get_db)):
    informe = db.query(InformeMedicoDB).filter(InformeMedicoDB.id == informe_id).first()
    if not informe:
        raise HTTPException(status_code=404, detail="Informe no encontrado.")
    if os.path.exists(informe.ruta_archivo):
        os.remove(informe.ruta_archivo)
    db.delete(informe)
    db.commit()
    return {"estado": "eliminado"}

# --- MODELOS PYDANTIC PARA SANITARIOS ---
class SanitarioRegistro(BaseModel):
    nombre: str
    numero_colegiado: str
    email: str
    password: str

class SanitarioLogin(BaseModel):
    email: str
    password: str

class EstadoGuardiaIn(BaseModel):
    disponible: bool
    latitud: Optional[float] = None
    longitud: Optional[float] = None

def hash_password(password: str) -> str:
    return hashlib.sha256(password.encode("utf-8")).hexdigest()

# --- ENDPOINTS DE AUTENTICACIÓN Y GUARDIA ---
@app.post("/api/v1/sanitarios/registro")
def registrar_sanitario(datos: SanitarioRegistro, db: Session = Depends(get_db)):
    existe = db.query(SanitarioDB).filter(
        (SanitarioDB.email == datos.email) | 
        (SanitarioDB.numero_colegiado == datos.numero_colegiado)
    ).first()
    
    if existe:
        raise HTTPException(status_code=400, detail="El email o número de colegiado ya está registrado.")

    nuevo_id = f"SAN-{uuid.uuid4().hex[:8].upper()}"
    nuevo_sanitario = SanitarioDB(
        id=nuevo_id,
        nombre=datos.nombre,
        numero_colegiado=datos.numero_colegiado,
        email=datos.email,
        password_hash=hash_password(datos.password),
        disponible=False
    )
    db.add(nuevo_sanitario)
    db.commit()
    db.refresh(nuevo_sanitario)

    return {
        "estado": "registrado",
        "sanitario_id": nuevo_sanitario.id,
        "nombre": nuevo_sanitario.nombre
    }

@app.post("/api/v1/sanitarios/login")
def login_sanitario(datos: SanitarioLogin, db: Session = Depends(get_db)):
    sanitario = db.query(SanitarioDB).filter(SanitarioDB.email == datos.email).first()
    
    if not sanitario or sanitario.password_hash != hash_password(datos.password):
        raise HTTPException(status_code=401, detail="Credenciales incorrectas.")

    token_sesion = secrets.token_hex(16)
    return {
        "estado": "autenticado",
        "token": token_sesion,
        "sanitario_id": sanitario.id,
        "nombre": sanitario.nombre,
        "numero_colegiado": sanitario.numero_colegiado
    }

@app.put("/api/v1/sanitarios/{sanitario_id}/estado")
def cambiar_estado_guardia(sanitario_id: str, datos: EstadoGuardiaIn, db: Session = Depends(get_db)):
    sanitario = db.query(SanitarioDB).filter(SanitarioDB.id == sanitario_id).first()
    if not sanitario:
        raise HTTPException(status_code=404, detail="Sanitario no encontrado.")

    sanitario.disponible = datos.disponible
    if datos.latitud is not None and datos.longitud is not None:
        sanitario.latitud = datos.latitud
        sanitario.longitud = datos.longitud

    db.commit()
    return {"estado": "actualizado", "disponible": sanitario.disponible}

# Sistema Distribuido Master-Worker en Docker y Kubernetes para Procesamiento Paralelo de Comprobantes XML/SOAP

Aplicación distribuida contenerizada con **Docker** y orquestada en **Kubernetes (Kind / Minikube / Docker Desktop)** para la validación, verificación criptográfica (HMAC-SHA256 + sellado iterativo) y consolidación exacta de lotes masivos de comprobantes electrónicos **XML/SOAP** (10,000 a 50,000 documentos) mediante el patrón **Master-Worker** con paso de mensajes asíncrono en **RabbitMQ**.

---

## 1. Arquitectura del Sistema

```text
  Cliente / Benchmark ──HTTP POST /jobs──▶ [ Pod: Master (FastAPI + Reductor Mutex) ]
                                                  │                    ▲
                              Publica particiones │                    │ Consume parciales
                                (chunks de 100)   ▼                    │ (confirm + ack)
                                         [ Pod: RabbitMQ Broker ]
                                      (tasks_queue  /  results_queue)
                                          │       │        │       │
                              prefetch=1  ▼       ▼        ▼       ▼
                                     [Worker-1] [Worker-2] ... [Worker-P]  (P = 1, 2, 4)
```

### Componentes
- **`src/processor.py`**: Motor compartido de parseo XML/SOAP, validación de RUC (Módulo-11), recálculo fiscal exacto en **centavos enteros** (evita errores de coma flotante), verificación HMAC-SHA256, sellado iterativo SHA-256 y cálculo de huella criptográfica conmutativa (`digest_xor_hex` + `integrity_digest_sha256`).
- **`src/generator.py`**: Generador determinístico por semilla (`seed`) de sobres `<soapenv:Envelope>` con inyección controlada (~5%) de anomalías (`INVALID_SIGNATURE`, `TOTAL_MISMATCH`, `SCHEMA_ERROR`).
- **`src/sequential.py`**: Versión secuencial de referencia que ejecuta exactamente el mismo motor `processor.py` en un solo hilo.
- **`src/master.py`**: Servicio coordinador FastAPI + consumidor/reductor RabbitMQ en segundo plano protegido con exclusión mutua (`threading.RLock`), tabla de idempotencia (`processed_chunks`) y reducción atómica.
- **`src/worker.py`**: Consumidor RabbitMQ con `prefetch_count=1`, `auto_ack=False`, confirmaciones de publicación (`confirm_delivery`) y manejo de `SIGTERM` para reencolado inmediato ante terminación del Pod.

---

## 2. Estructura del Repositorio

```text
├── Dockerfile.master           # Imagen ligera Python 3.13-slim para el Master
├── Dockerfile.worker           # Imagen mínima Python 3.13-slim + pika para el Worker
├── kind-config.yaml            # Configuración de clúster Kind con NodePort 30080
├── requirements.txt            # Dependencias locales (benchmarks, gráficos, tests)
├── requirements-master.txt     # Dependencias exclusivas de la imagen Master
├── requirements-worker.txt     # Dependencias exclusivas de la imagen Worker
├── k8s/
│   ├── 01-configmap.yaml       # ConfigMap + Secret (sin IPs fijas en código)
│   ├── 02-rabbitmq.yaml        # Deployment y Service ClusterIP de RabbitMQ
│   ├── 03-master.yaml          # Deployment, Probes y Service NodePort (30080) del Master
│   └── 04-worker.yaml          # Deployment escalable de Workers (requests/limits CPU y RAM)
├── src/                        # Código fuente Python
├── scripts/                    # Benchmarks (P=1,2,4), prueba de fallos, gráficos y reporte PDF
├── tests/                      # Pruebas unitarias de correctitud e idempotencia
└── docs/                       # Informe técnico PDF y gráficos comparativos
```

---

## 3. Despliegue desde Cero y Sustentación en Vivo (10 minutos)

### Paso 1: Crear clúster Kind (si usas Kind) y construir imágenes Docker
```powershell
kind create cluster --config kind-config.yaml
docker buildx build --provenance=false --load -f Dockerfile.master -t paralela-master:1.0 .
docker buildx build --provenance=false --load -f Dockerfile.worker -t paralela-worker:1.0 .
kind load docker-image paralela-master:1.0 paralela-worker:1.0 --name paralela
```

### Paso 2: Desplegar todos los manifiestos en Kubernetes
```powershell
kubectl apply -f k8s/
kubectl get pods -w
```
Esperar hasta que `rabbitmq`, `master` y `worker` estén `1/1 Running`.

### Paso 3: Prueba de Correctitud y Corrida Comparativa (`P = 1` vs `P = 4`)
1. Ejecutar versión secuencial de referencia (`30,000` comprobantes):
   ```powershell
   python -m src.sequential --count 30000 --rounds 2000 --seed 42 --output results/seq_demo.json
   ```
2. Ejecutar lote en Kubernetes con `P = 1` réplica:
   ```powershell
   kubectl scale deployment/worker --replicas=1
   kubectl rollout status deployment/worker
   Invoke-RestMethod -Method Post -Uri http://localhost:30080/jobs -ContentType "application/json" -Body '{"num_comprobantes":30000,"chunk_size":100,"seed":42,"hash_rounds":2000,"wait":true}'
   ```
3. Escalar dinámicamente a `P = 4` réplicas y repetir:
   ```powershell
   kubectl scale deployment/worker --replicas=4
   kubectl rollout status deployment/worker
   Invoke-RestMethod -Method Post -Uri http://localhost:30080/jobs -ContentType "application/json" -Body '{"num_comprobantes":30000,"chunk_size":100,"seed":42,"hash_rounds":2000,"wait":true}'
   ```
   Verificar que `consolidated.integrity_digest_sha256` y `grand_total_centavos` coincidan **exactamente** con `results/seq_demo.json`.

### Paso 4: Prueba en Vivo de Tolerancia a Fallos (`kubectl delete pod`)
```powershell
# En una terminal observar los Pods en tiempo real:
kubectl get pods -l app=worker -w

# En otra terminal ejecutar la prueba en vivo (envía 30,000 XML y elimina un Pod Worker a mitad del lote):
python scripts/test_fault_tolerance.py --count 30000 --replicas 4
```
También se puede lanzar un job asíncrono (`"wait": false`) y ejecutar manualmente `kubectl delete pod <worker-pod-name>` mientras avanza la barra de progreso en `GET http://localhost:30080/jobs/<job_id>`.

---

## 4. Suite Completa de Pruebas y Generación del Informe PDF

```powershell
python -m unittest discover -s tests -v
python scripts/run_benchmarks.py --count 30000 --rounds 2000 --runs 3
python scripts/test_fault_tolerance.py --count 30000 --replicas 4
python scripts/generate_charts.py
python scripts/build_report.py
```

# 📘 Manual Técnico de Despliegue, Observabilidad y Resiliencia en Kubernetes

**Proyecto:** AgroTecno  
**Unidad Didáctica:** Orquestadores y Automatización de Software (OAS)  
**Entorno:** AWS Academy Learner Lab  
**Autora:** Carolina Ortiz  

---

## 📑 Índice de Contenidos
1. [Arquitectura General y Migración desde TCC](#1-arquitectura-general-y-migración-desde-tcc)
2. [Fase 1: Infraestructura del Clúster en AWS Learner Lab](#2-fase-1-infraestructura-del-clúster-en-aws-learner-lab)
3. [Fase 2: Contenerización, Métricas e Integración con Kafka](#3-fase-2-contenerización-métricas-e-integración-con-kafka)
4. [Fase 3: Despliegue en Kubernetes, Kafka, Prometheus y Grafana](#4-fase-3-despliegue-en-kubernetes-kafka-prometheus-y-grafana)
5. [Fase 4: Inyección de Fallas, Análisis de Causa Raíz y Resolución](#5-fase-4-inyección-de-fallas-análisis-de-causa-raíz-y-resolución)

---

## 1. Arquitectura General y Migración desde TCC

Tomando como base la solución desplegada previamente en **TCC (Taller de Cloud Computing)**, se migró la capa de presentación y los microservicios de aplicación hacia un **clúster de Kubernetes (K3s) multi-nodo** en **AWS Academy Learner Lab**, reutilizando la capa de datos gestionada en AWS (**Amazon RDS SQL Server** y **Amazon EC2 MongoDB**) e integrando un stack de mensajería y observabilidad en tiempo real con **Apache Kafka (KRaft)**, **Prometheus** y **Grafana**.

```mermaid
flowchart TD
    User["Usuario / Navegador"] --> Ingress["Traefik Ingress (:80) / NodePort\nIP Pública EC2 k8s-master"]

    subgraph K8S ["Clúster Kubernetes K3s (2x EC2 t3.medium — us-east-1a)"]
        subgraph AppNS ["Namespace: agrotecno"]
            FE["Deployment: agrotecno-frontend\n(React + Vite + Nginx :80)"]
            BE["Deployment: agrotecno-backend-java\n(Spring Boot WebFlux :5000)\n/actuator/prometheus + Kafka Producer"]
            BA["Deployment: agrotecno-backend-python\n(Flask + Gunicorn :5000)\n/metrics"]
            CONS["Deployment: agrotecno-kafka-consumer\n(Python Worker :8000/metrics)\n+ HPA (1 a 4 réplicas, CPU 40%)"]
            KAFKA["Deployment: kafka\n(Apache Kafka 3.7 KRaft :9092)\nTópico: agrotecno-events (6 particiones)"]
            KEXP["Deployment: kafka-exporter\n(:9308 /metrics)"]
        end

        subgraph MonNS ["Namespace: monitoring"]
            PROM["Prometheus (:30090)\nScrape K8s + Kafka + Apps"]
            GRAF["Grafana (:30030)\nDashboard en Tiempo Real"]
        end
    end

    subgraph DatosAWS ["Capa de Datos Reutilizada de TCC"]
        RDS["Amazon RDS\nSQL Server Express 2022 (:1433)\nagroTecno_db"]
        MONGO["Amazon EC2 (t3.small)\nMongoDB 7.0 (:27017)\nAgroTecnoDB"]
    end

    Ingress -->|/ | FE
    Ingress -->|/v1/api, /swagger-ui.html | BE
    Ingress -->|/api/v1, /swagger | BA
    Ingress -->|:30030 | GRAF

    BE -->|Produce eventos| KAFKA
    KAFKA -->|Consume eventos| CONS
    BE -->|R2DBC :1433| RDS
    BE -->|Reactive Mongo :27017| MONGO
    BA -->|PyODBC :1433| RDS
    BA -->|PyMongo :27017| MONGO

    KAFKA --> KEXP
    PROM -->|ServiceMonitor| KEXP
    PROM -->|ServiceMonitor| BE
    PROM -->|ServiceMonitor| BA
    PROM -->|ServiceMonitor| CONS
    GRAF --> PROM
```

### Tabla Comparativa de Migración (TCC → OAS Kubernetes)

| Componente | Servicio en TCC | Servicio en OAS (Kubernetes) | Imagen / Puerto |
| :--- | :--- | :--- | :--- |
| **Frontend Web** | Amazon S3 | Deployment `agrotecno-frontend` + Traefik Ingress | `carolinaortiz/agrotecno-fe:v1` (`:80`) |
| **Backend Transaccional** | AWS Elastic Beanstalk (Java 21) | Deployment `agrotecno-backend-java` | `carolinaortiz/agrotecno-be:v1` (`:5000`) |
| **Backend Analítico** | AWS Elastic Beanstalk (Python 3.11) | Deployment `agrotecno-backend-python` | `carolinaortiz/agrotecno-ba:v1` (`:5000`) |
| **Procesador de Eventos** | *(Nuevo en OAS)* | Deployment `agrotecno-kafka-consumer` + **HPA** | `carolinaortiz/agrotecno-ba:v1` (`:8000/metrics`) |
| **Mensajería Event-Driven** | *(Nuevo en OAS)* | Apache Kafka 3.7 (KRaft) + Kafka Exporter | `apache/kafka:3.7.0` (`:9092`) / `:9308` |
| **Observabilidad** | *(Nuevo en OAS)* | `kube-prometheus-stack` (Prometheus + Grafana) | NodePort `:30090` / `:30030` |
| **BD Relacional** | Amazon RDS (SQL Server) | Reutilizada de TCC (`t07-sqlserver`) | `:1433` (`agroTecno_db`) |
| **BD NoSQL** | Amazon EC2 (MongoDB 7.0) | Reutilizada de TCC (`ec2-mongodb`) | `:27017` (`AgroTecnoDB`) |

---

## 2. Fase 1: Infraestructura del Clúster en AWS Learner Lab

### 2.1. Creación de Instancias EC2 (`k8s-master` y `k8s-worker`)

En **AWS Console → EC2 → Launch instances**, aprovisionar **2 instancias** dentro de la misma VPC y Zona de Disponibilidad (`us-east-1a`):

| Parámetro | Nodo Master | Nodo Worker |
| :--- | :--- | :--- |
| **Nombre** | `k8s-master` | `k8s-worker` |
| **AMI** | Ubuntu Server 24.04 LTS (x86_64) | Ubuntu Server 24.04 LTS (x86_64) |
| **Tipo de instancia** | `t3.medium` (2 vCPU, 4 GB RAM) | `t3.medium` (2 vCPU, 4 GB RAM) |
| **Almacenamiento** | `20 GiB` (gp3) | `20 GiB` (gp3) |
| **Par de claves** | `.pem` propio (RSA) | `.pem` propio (RSA) |

### 2.2. Reglas del Security Group (`k8s-agrotecno`)

Asignar a **ambas instancias** las siguientes reglas de entrada (*Inbound rules*):

| Tipo | Protocolo | Puerto | Origen | Propósito |
| :--- | :--- | :--- | :--- | :--- |
| SSH | TCP | `22` | `0.0.0.0/0` | Administración SSH / SCP |
| HTTP | TCP | `80` | `0.0.0.0/0` | Traefik Ingress (AgroTecno Web & APIs) |
| Custom TCP | TCP | `6443` | `0.0.0.0/0` | API Server de Kubernetes |
| Custom TCP | TCP | `30000-32767` | `0.0.0.0/0` | NodePorts (Grafana `:30030`, Prometheus `:30090`) |
| **Custom UDP** | **UDP** | **`8472`** | `172.31.0.0/16` | Red interna de pods Flannel VXLAN entre nodos |
| Custom TCP | TCP | `10250` | `172.31.0.0/16` | Kubelet (Metrics Server, HPA, `kubectl logs`) |
| Custom TCP | TCP | `9100` | `172.31.0.0/16` | Node Exporter (métricas de hardware del nodo) |

### 2.3. Instalación de K3s y Helm (Clúster Multi-Nodo)

1. **En `k8s-master` (EC2 Instance Connect):**

```bash
# Instalar Control Plane de K3s
curl -sfL [https://get.k3s.io](https://get.k3s.io) | sh -

# Configurar kubeconfig para el usuario ubuntu
mkdir -p ~/.kube
sudo cp /etc/rancher/k3s/k3s.yaml ~/.kube/config
sudo chown $(id -u):$(id -g) ~/.kube/config
echo 'export KUBECONFIG=~/.kube/config' >> ~/.bashrc
export KUBECONFIG=~/.kube/config

# Instalar Helm 3
curl [https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3](https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3) | bash

# Obtener IP privada del Master y Token de unión
hostname -I
sudo cat /var/lib/rancher/k3s/server/node-token
```

2. **En `k8s-worker` (EC2 Instance Connect):**

```bash
curl -sfL [https://get.k3s.io](https://get.k3s.io) | K3S_URL=https://<IP-PRIVADA-MASTER>:6443 K3S_TOKEN=<TOKEN> sh -
```

3. **Verificación del clúster en `k8s-master`:**

```bash
kubectl get nodes -o wide
```

---

## 3. Fase 2: Contenerización, Métricas e Integración con Kafka

> Archivos modificados y creados en los 3 repositorios base (`ASE251S4_T07-be`, `ASE251S4_T07_ba` y `ASE251S4_T07-fe`) para habilitar métricas de **Prometheus**, mensajería con **Apache Kafka** y empaquetado con **Docker**.

### 3.1. Backend Java (`ASE251S4_T07-be`)

#### 1. Dependencias en `pom.xml`

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

#### 2. Configuración en `src/main/resources/application.yml`

```yaml
spring:
  # ... (mantener configuración de mongodb, r2dbc y jackson) ...
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

management:
  endpoints:
    web:
      exposure:
        include: health,info,prometheus,metrics
  endpoint:
    health:
      show-details: always
  metrics:
    tags:
      application: agrotecno-be
```

#### 3. Controlador REST `src/main/java/pe/edu/vallegrande/agrotecno/rest/KafkaEventRest.java`

```java
package pe.edu.vallegrande.agrotecno.rest;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/v1/api/events")
@CrossOrigin(origins = "*")
public class KafkaEventRest {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private static final List<byte[]> OOM_HOLDER = new ArrayList<>();

    @Value("${agrotecno.kafka.topic:agrotecno-events}")
    private String topic;

    public KafkaEventRest(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping("/health")
    public Mono> health() {
        return Mono.just(Map.of(
                "status", "UP",
                "service", "agrotecno-be",
                "kafkaTopic", topic,
                "timestamp", Instant.now().toString()
        ));
    }

    @PostMapping
    public Mono> publishEvent(@RequestBody(required = false) Map<String, Object> payload) {
        String eventType = payload != null && payload.get("type") != null
                ? payload.get("type").toString()
                : "AGROTECNO_OPERATION";
        String body = "{\"type\":\"" + eventType + "\",\"timestamp\":\"" + Instant.now() + "\",\"source\":\"agrotecno-be\"}";
        kafkaTemplate.send(topic, eventType, body);
        return Mono.just(Map.of(
                "status", "SENT",
                "topic", topic,
                "eventType", eventType
        ));
    }

    @PostMapping("/burst")
    public Mono> publishBurst(
            @RequestParam(defaultValue = "2000") int count,
            @RequestParam(defaultValue = "SALE_EVENT") String type) {
        int safeCount = Math.min(Math.max(count, 1), 50000);
        for (int i = 0; i < safeCount; i++) {
            String key = "partition-key-" + (i % 6);
            String body = "{\"id\":" + i + ",\"type\":\"" + type + "\",\"ts\":\"" + Instant.now() + "\"}";
            kafkaTemplate.send(topic, key, body);
        }
        return Mono.just(Map.of(
                "status", "BURST_SENT",
                "topic", topic,
                "messagesSent", safeCount,
                "type", type
        ));
    }

    @PostMapping("/simulate-oom")
    public Mono> simulateOom(@RequestParam(defaultValue = "512") int mb) {
        for (int i = 0; i < mb; i++) {
            OOM_HOLDER.add(new byte[1024 * 1024]);
        }
        return Mono.just(Map.of(
                "status", "ALLOCATED",
                "allocatedMb", OOM_HOLDER.size()
        ));
    }
}
```

#### 4. `Dockerfile` (`ASE251S4_T07-be`)

```dockerfile
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY target/agrotecno-0.0.1-SNAPSHOT.jar app.jar
EXPOSE 5000
ENV JAVA_OPTS="-Xms128m -Xmx384m"
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar"]
```

---

### 3.2. Backend Python Analítico y Consumidor Kafka (`ASE251S4_T07_ba`)

#### 1. Dependencias en `requirements.txt`

```text
prometheus-flask-exporter==0.23.1
kafka-python-ng==2.2.3
```

#### 2. Instrumentación en `app/main.py`

```python
from flask import Flask
from prometheus_flask_exporter import PrometheusMetrics

app = Flask(__name__)
app.json.ensure_ascii = False
metrics = PrometheusMetrics(app, group_by="endpoint")
```

#### 3. Worker Consumidor `kafka_consumer.py`

```python
"""Kafka event consumer worker for AgroTecno analytics with Prometheus metrics."""

import hashlib
import logging
import os
import time

from kafka import KafkaConsumer
from prometheus_client import Counter, Gauge, start_http_server

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [agrotecno-consumer]: %(message)s",
)
logger = logging.getLogger("agrotecno.consumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "agrotecno-events")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "agrotecno-analytics-group")
CPU_ITERATIONS = int(os.getenv("CONSUMER_CPU_ITERATIONS", "15000"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

MESSAGES_PROCESSED = Counter(
    "agrotecno_kafka_messages_processed_total",
    "Total Kafka events processed by AgroTecno analytics consumer",
)
CONSUMER_UP = Gauge(
    "agrotecno_kafka_consumer_up",
    "1 if Kafka consumer is connected and running",
)


def create_consumer() -> KafkaConsumer:
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                auto_commit_interval_ms=2000,
                value_deserializer=lambda m: m.decode("utf-8", errors="ignore"),
            )
            logger.info(
                "Connected to Kafka %s | topic=%s | group=%s",
                KAFKA_BOOTSTRAP_SERVERS,
                KAFKA_TOPIC,
                KAFKA_GROUP_ID,
            )
            CONSUMER_UP.set(1)
            return consumer
        except Exception as exc:
            CONSUMER_UP.set(0)
            logger.warning("Waiting for Kafka (%s): %s", KAFKA_BOOTSTRAP_SERVERS, exc)
            time.sleep(5)


def main() -> None:
    start_http_server(METRICS_PORT)
    logger.info("Prometheus metrics server listening on :%s/metrics", METRICS_PORT)

    consumer = create_consumer()
    processed = 0

    for msg in consumer:
        if CPU_ITERATIONS > 0:
            hashlib.pbkdf2_hmac("sha256", msg.value.encode("utf-8"), b"agrotecno", CPU_ITERATIONS)
        MESSAGES_PROCESSED.inc()
        processed += 1
        if processed % 100 == 0:
            logger.info(
                "Processed %d messages (last partition=%s offset=%s)",
                processed,
                msg.partition,
                msg.offset,
            )


if __name__ == "__main__":
    main()
```

#### 4. `Dockerfile` y `.dockerignore` (`ASE251S4_T07_ba`)

**`Dockerfile`:**

```dockerfile
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ACCEPT_EULA=Y

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl gnupg2 unixodbc unixodbc-dev gcc g++ ca-certificates \
    && curl -fsSL [https://packages.microsoft.com/keys/microsoft.asc](https://packages.microsoft.com/keys/microsoft.asc) | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64,arm64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] [https://packages.microsoft.com/debian/12/prod](https://packages.microsoft.com/debian/12/prod) bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update && apt-get install -y --no-install-recommends msodbcsql18 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY application.py kafka_consumer.py ./
COPY app ./app

EXPOSE 5000
CMD ["gunicorn", "--bind", "0.0.0.0:5000", "--workers", "2", "--threads", "2", "application:application"]
```

**`.dockerignore`:**

```text
__pycache__
*.pyc
*.zip
.git
.ebextensions
tests
```

---

### 3.3. Frontend Web (`ASE251S4_T07-fe`)

#### 1. Resolución dinámica de host en `src/shared/utils/http.ts`

```ts
const rawHost = import.meta.env.VITE_API_BACKEND || 'localhost:8082';
const configuredHost =
  rawHost === 'auto' && typeof window !== 'undefined'
    ? window.location.host
    : rawHost;
const BACKEND_HOST = configuredHost
  .replace(/^https?:\/\//, '')
  .replace(/\/+$/, '');
const PROTOCOL =
  rawHost === 'auto' && typeof window !== 'undefined'
    ? window.location.protocol.replace(':', '')
    : import.meta.env.VITE_API_PROTOCOL || 'http';
const BASE_PATH = import.meta.env.VITE_API_BASE_PATH || '/v1/api';
```

#### 2. `nginx.conf`, `Dockerfile` y `.dockerignore` (`ASE251S4_T07-fe`)

**`nginx.conf`:**

```nginx
server {
    listen 80;
    server_name _;

    root /usr/share/nginx/html;
    index index.html;

    location / {
        try_files $uri $uri/ /index.html;
    }

    location /health {
        access_log off;
        return 200 "OK";
    }
}
```

**`Dockerfile`:**

```dockerfile
FROM node:20-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY . .
ENV VITE_API_BACKEND=auto \
    VITE_API_PROTOCOL=http \
    VITE_API_BASE_PATH=/v1/api
RUN npm run build

FROM nginx:alpine
COPY --from=build /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
```

**`.dockerignore`:**

```text
node_modules
dist
.git
*.log
```

---

### 3.4. Compilación y Publicación en Docker Hub (`carolinaortiz`)

```powershell
# 1. Compilar el Backend Java
cd C:\Users\Usuario\Desktop\AWS\ASE251S4_T07-be
.\mvnw.cmd clean package -DskipTests

# 2. Iniciar sesión en Docker Hub
docker login

# 3. Construir las 3 imágenes para arquitectura x86_64 (EC2)
docker build --platform linux/amd64 -t carolinaortiz/agrotecno-be:v1 C:\Users\Usuario\Desktop\AWS\ASE251S4_T07-be
docker build --platform linux/amd64 -t carolinaortiz/agrotecno-ba:v1 C:\Users\Usuario\Desktop\AWS\ASE251S4_T07_ba
docker build --platform linux/amd64 -t carolinaortiz/agrotecno-fe:v1 C:\Users\Usuario\Desktop\AWS\ASE251S4_T07-fe

# 4. Subir las 3 imágenes al registro
docker push carolinaortiz/agrotecno-be:v1
docker push carolinaortiz/agrotecno-ba:v1
docker push carolinaortiz/agrotecno-fe:v1
```

---

## 4. Fase 3: Despliegue en Kubernetes, Kafka, Prometheus y Grafana

### Resumen de Manifiestos (`~/k8s-oas/`)

| Archivo | Descripción |
| :--- | :--- |
| `00-namespace.yaml` | Crea el espacio de nombres `agrotecno`. |
| `01-configmap-secret.yaml` | Define variables de entorno y credenciales de SQL Server, MongoDB y Kafka. |
| `02-kafka.yaml` | Despliega Apache Kafka 3.7 (KRaft, 6 particiones) y `kafka-exporter` (`:9308`). |
| `03-backend-java.yaml` | Deployment y Service del backend transaccional Spring Boot (`:5000`). |
| `04-backend-python.yaml` | Deployment y Service del backend analítico Flask (`:5000`). |
| `05-kafka-consumer-hpa.yaml` | Worker consumidor de Kafka (`:8000`) con `HorizontalPodAutoscaler` (1 a 4 réplicas, CPU 40%). |
| `06-frontend.yaml` | Deployment y Service del frontend React servido con Nginx (`:80`). |
| `07-ingress.yaml` | Reglas de enrutamiento Traefik Ingress para `/`, `/v1/api` y `/api`. |
| `08-servicemonitors.yaml` | Objetos `ServiceMonitor` para el scraping automático de métricas en Prometheus cada 10s. |
| `deploy-all.sh` | Script maestro que instala `kube-prometheus-stack` vía Helm y aplica todos los manifiestos. |

### 4.1. Preparar Directorio y Variables de Entorno

```bash
mkdir -p ~/k8s-oas && cd ~/k8s-oas

cat <<'EOF' > 00-namespace.yaml
apiVersion: v1
kind: Namespace
metadata:
  name: agrotecno
  labels:
    app.kubernetes.io/part-of: agrotecno
EOF

cat <<'EOF' > 01-configmap-secret.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: agrotecno-config
  namespace: agrotecno
data:
  PORT: "5000"
  MONGODB_DATABASE: "AgroTecnoDB"
  SQLSERVER_HOST: "<TU-ENDPOINT-RDS-SQLSERVER>"
  SQLSERVER_PORT: "1433"
  SQLSERVER_DATABASE: "agroTecno_db"
  SQLSERVER_DRIVER: "ODBC Driver 18 for SQL Server"
  SQLSERVER_TRUST_SERVER_CERTIFICATE: "yes"
  KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
  KAFKA_TOPIC: "agrotecno-events"
  KAFKA_GROUP_ID: "agrotecno-analytics-group"
  CONSUMER_CPU_ITERATIONS: "15000"
---
apiVersion: v1
kind: Secret
metadata:
  name: agrotecno-secrets
  namespace: agrotecno
type: Opaque
stringData:
  MONGODB_URI: "mongodb://<TU-IP-PUBLICA-MONGODB>:27017/AgroTecnoDB"
  R2DBC_URL: "r2dbc:mssql://<TU-ENDPOINT-RDS-SQLSERVER>:1433/agroTecno_db?trustServerCertificate=true"
  DB_USER: "sa"
  DB_PASSWORD: "<TU-PASSWORD-RDS>"
  SQLSERVER_USER: "sa"
  SQLSERVER_PASSWORD: "<TU-PASSWORD-RDS>"
EOF
```

### 4.2. Manifiesto de Apache Kafka y Kafka Exporter (`02-kafka.yaml`)

```bash
cat <<'EOF' > 02-kafka.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka
  namespace: agrotecno
  labels:
    app: kafka
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      containers:
        - name: kafka
          image: apache/kafka:3.7.0
          ports:
            - containerPort: 9092
              name: kafka
            - containerPort: 9093
              name: controller
          env:
            - name: KAFKA_NODE_ID
              value: "1"
            - name: KAFKA_PROCESS_ROLES
              value: "broker,controller"
            - name: KAFKA_LISTENERS
              value: "PLAINTEXT://:9092,CONTROLLER://:9093"
            - name: KAFKA_ADVERTISED_LISTENERS
              value: "PLAINTEXT://kafka.agrotecno.svc.cluster.local:9092"
            - name: KAFKA_CONTROLLER_LISTENER_NAMES
              value: "CONTROLLER"
            - name: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
              value: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
            - name: KAFKA_CONTROLLER_QUORUM_VOTERS
              value: "1@localhost:9093"
            - name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
              value: "1"
            - name: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
              value: "1"
            - name: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR
              value: "1"
            - name: KAFKA_NUM_PARTITIONS
              value: "6"
            - name: KAFKA_AUTO_CREATE_TOPICS_ENABLE
              value: "true"
            - name: KAFKA_HEAP_OPTS
              value: "-Xmx512M -Xms256M"
          resources:
            requests:
              cpu: "200m"
              memory: "384Mi"
            limits:
              cpu: "800m"
              memory: "768Mi"
          readinessProbe:
            tcpSocket:
              port: 9092
            initialDelaySeconds: 20
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: kafka
  namespace: agrotecno
  labels:
    app: kafka
spec:
  ports:
    - name: kafka
      port: 9092
      targetPort: 9092
  selector:
    app: kafka
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-exporter
  namespace: agrotecno
  labels:
    app: kafka-exporter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka-exporter
  template:
    metadata:
      labels:
        app: kafka-exporter
    spec:
      containers:
        - name: kafka-exporter
          image: danielqsj/kafka-exporter:latest
          args:
            - "--kafka.server=kafka.agrotecno.svc.cluster.local:9092"
            - "--refresh.metadata=10s"
          ports:
            - containerPort: 9308
              name: metrics
          resources:
            requests:
              cpu: "50m"
              memory: "64Mi"
            limits:
              cpu: "200m"
              memory: "128Mi"
---
apiVersion: v1
kind: Service
metadata:
  name: kafka-exporter
  namespace: agrotecno
  labels:
    app: kafka-exporter
spec:
  ports:
    - name: metrics
      port: 9308
      targetPort: 9308
  selector:
    app: kafka-exporter
EOF
```

### 4.3. Manifiestos de Microservicios, Consumidor HPA y Frontend

```bash
cat <<'EOF' > 03-backend-java.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agrotecno-backend-java
  namespace: agrotecno
  labels:
    app: agrotecno-backend-java
spec:
  replicas: 1
  selector:
    matchLabels:
      app: agrotecno-backend-java
  template:
    metadata:
      labels:
        app: agrotecno-backend-java
    spec:
      containers:
        - name: backend-java
          image: carolinaortiz/agrotecno-be:v1
          imagePullPolicy: Always
          ports:
            - containerPort: 5000
              name: http
          env:
            - name: JAVA_OPTS
              value: "-Xms128m -Xmx384m"
          envFrom:
            - configMapRef:
                name: agrotecno-config
            - secretRef:
                name: agrotecno-secrets
          resources:
            requests:
              cpu: "200m"
              memory: "384Mi"
            limits:
              cpu: "700m"
              memory: "640Mi"
          readinessProbe:
            httpGet:
              path: /v1/api/events/health
              port: 5000
            initialDelaySeconds: 25
            periodSeconds: 10
            timeoutSeconds: 5
          livenessProbe:
            httpGet:
              path: /v1/api/events/health
              port: 5000
            initialDelaySeconds: 45
            periodSeconds: 15
            timeoutSeconds: 5
---
apiVersion: v1
kind: Service
metadata:
  name: agrotecno-backend-java
  namespace: agrotecno
  labels:
    app: agrotecno-backend-java
spec:
  ports:
    - name: http
      port: 5000
      targetPort: 5000
  selector:
    app: agrotecno-backend-java
EOF

cat <<'EOF' > 04-backend-python.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agrotecno-backend-python
  namespace: agrotecno
  labels:
    app: agrotecno-backend-python
spec:
  replicas: 1
  selector:
    matchLabels:
      app: agrotecno-backend-python
  template:
    metadata:
      labels:
        app: agrotecno-backend-python
    spec:
      containers:
        - name: backend-python
          image: carolinaortiz/agrotecno-ba:v1
          imagePullPolicy: Always
          ports:
            - containerPort: 5000
              name: http
          envFrom:
            - configMapRef:
                name: agrotecno-config
            - secretRef:
                name: agrotecno-secrets
          resources:
            requests:
              cpu: "100m"
              memory: "192Mi"
            limits:
              cpu: "500m"
              memory: "384Mi"
          readinessProbe:
            httpGet:
              path: /metrics
              port: 5000
            initialDelaySeconds: 15
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: agrotecno-backend-python
  namespace: agrotecno
  labels:
    app: agrotecno-backend-python
spec:
  ports:
    - name: http
      port: 5000
      targetPort: 5000
  selector:
    app: agrotecno-backend-python
EOF

cat <<'EOF' > 05-kafka-consumer-hpa.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agrotecno-kafka-consumer
  namespace: agrotecno
  labels:
    app: agrotecno-kafka-consumer
spec:
  replicas: 1
  selector:
    matchLabels:
      app: agrotecno-kafka-consumer
  template:
    metadata:
      labels:
        app: agrotecno-kafka-consumer
    spec:
      containers:
        - name: kafka-consumer
          image: carolinaortiz/agrotecno-ba:v1
          imagePullPolicy: Always
          command: ["python", "-u", "kafka_consumer.py"]
          ports:
            - containerPort: 8000
              name: metrics
          envFrom:
            - configMapRef:
                name: agrotecno-config
            - secretRef:
                name: agrotecno-secrets
          resources:
            requests:
              cpu: "150m"
              memory: "128Mi"
            limits:
              cpu: "400m"
              memory: "256Mi"
---
apiVersion: v1
kind: Service
metadata:
  name: agrotecno-kafka-consumer
  namespace: agrotecno
  labels:
    app: agrotecno-kafka-consumer
spec:
  ports:
    - name: metrics
      port: 8000
      targetPort: 8000
  selector:
    app: agrotecno-kafka-consumer
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: agrotecno-kafka-consumer-hpa
  namespace: agrotecno
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: agrotecno-kafka-consumer
  minReplicas: 1
  maxReplicas: 4
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 40
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 15
      policies:
        - type: Pods
          value: 2
          periodSeconds: 15
    scaleDown:
      stabilizationWindowSeconds: 60
EOF

cat <<'EOF' > 06-frontend.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agrotecno-frontend
  namespace: agrotecno
  labels:
    app: agrotecno-frontend
spec:
  replicas: 1
  selector:
    matchLabels:
      app: agrotecno-frontend
  template:
    metadata:
      labels:
        app: agrotecno-frontend
    spec:
      containers:
        - name: frontend
          image: carolinaortiz/agrotecno-fe:v1
          imagePullPolicy: Always
          ports:
            - containerPort: 80
              name: http
          resources:
            requests:
              cpu: "50m"
              memory: "64Mi"
            limits:
              cpu: "200m"
              memory: "128Mi"
          readinessProbe:
            httpGet:
              path: /health
              port: 80
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: agrotecno-frontend
  namespace: agrotecno
  labels:
    app: agrotecno-frontend
spec:
  ports:
    - name: http
      port: 80
      targetPort: 80
  selector:
    app: agrotecno-frontend
EOF
```

### 4.4. Ingress, ServiceMonitors y Script de Despliegue (`deploy-all.sh`)

```bash
cat <<'EOF' > 07-ingress.yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: agrotecno-ingress
  namespace: agrotecno
  annotations:
    traefik.ingress.kubernetes.io/router.entrypoints: web
spec:
  rules:
    - http:
        paths:
          - path: /v1/api
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-java
                port:
                  number: 5000
          - path: /swagger-ui.html
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-java
                port:
                  number: 5000
          - path: /webjars
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-java
                port:
                  number: 5000
          - path: /api-docs
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-java
                port:
                  number: 5000
          - path: /actuator
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-java
                port:
                  number: 5000
          - path: /api
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-python
                port:
                  number: 5000
          - path: /swagger
            pathType: Prefix
            backend:
              service:
                name: agrotecno-backend-python
                port:
                  number: 5000
          - path: /
            pathType: Prefix
            backend:
              service:
                name: agrotecno-frontend
                port:
                  number: 80
EOF

cat <<'EOF' > 08-servicemonitors.yaml
apiVersion: [monitoring.coreos.com/v1](https://monitoring.coreos.com/v1)
kind: ServiceMonitor
metadata:
  name: kafka-exporter-monitor
  namespace: monitoring
  labels:
    release: monitoring
spec:
  namespaceSelector:
    matchNames:
      - agrotecno
  selector:
    matchLabels:
      app: kafka-exporter
  endpoints:
    - port: metrics
      path: /metrics
      interval: 10s
---
apiVersion: [monitoring.coreos.com/v1](https://monitoring.coreos.com/v1)
kind: ServiceMonitor
metadata:
  name: agrotecno-be-monitor
  namespace: monitoring
  labels:
    release: monitoring
spec:
  namespaceSelector:
    matchNames:
      - agrotecno
  selector:
    matchLabels:
      app: agrotecno-backend-java
  endpoints:
    - port: http
      path: /actuator/prometheus
      interval: 10s
---
apiVersion: [monitoring.coreos.com/v1](https://monitoring.coreos.com/v1)
kind: ServiceMonitor
metadata:
  name: agrotecno-ba-monitor
  namespace: monitoring
  labels:
    release: monitoring
spec:
  namespaceSelector:
    matchNames:
      - agrotecno
  selector:
    matchLabels:
      app: agrotecno-backend-python
  endpoints:
    - port: http
      path: /metrics
      interval: 10s
---
apiVersion: [monitoring.coreos.com/v1](https://monitoring.coreos.com/v1)
kind: ServiceMonitor
metadata:
  name: agrotecno-consumer-monitor
  namespace: monitoring
  labels:
    release: monitoring
spec:
  namespaceSelector:
    matchNames:
      - agrotecno
  selector:
    matchLabels:
      app: agrotecno-kafka-consumer
  endpoints:
    - port: metrics
      path: /metrics
      interval: 10s
EOF

cat <<'EOF' > deploy-all.sh
#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=== [1/3] Instalando Prometheus y Grafana (kube-prometheus-stack) ==="
helm repo add prometheus-community [https://prometheus-community.github.io/helm-charts](https://prometheus-community.github.io/helm-charts) >/dev/null 2>&1 || true
helm repo update

kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install monitoring prometheus-community/kube-prometheus-stack \
  --namespace monitoring \
  --set grafana.service.type=NodePort \
  --set grafana.service.nodePort=30030 \
  --set grafana.adminPassword=admin123 \
  --set prometheus.service.type=NodePort \
  --set prometheus.service.nodePort=30090 \
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
  --set alertmanager.enabled=false

echo "=== [2/3] Aplicando manifiestos de AgroTecno, Kafka, HPA y ServiceMonitors ==="
kubectl apply -f "${SCRIPT_DIR}/00-namespace.yaml"
kubectl apply -f "${SCRIPT_DIR}/01-configmap-secret.yaml"
kubectl apply -f "${SCRIPT_DIR}/02-kafka.yaml"
kubectl apply -f "${SCRIPT_DIR}/03-backend-java.yaml"
kubectl apply -f "${SCRIPT_DIR}/04-backend-python.yaml"
kubectl apply -f "${SCRIPT_DIR}/05-kafka-consumer-hpa.yaml"
kubectl apply -f "${SCRIPT_DIR}/06-frontend.yaml"
kubectl apply -f "${SCRIPT_DIR}/07-ingress.yaml"
kubectl apply -f "${SCRIPT_DIR}/08-servicemonitors.yaml"

echo "=== [3/3] Estado actual del clúster ==="
kubectl get pods,svc,ingress,hpa -n agrotecno -o wide
EOF
```

### 4.5. Ejecución y Validación del Entorno

```bash
# Ejecutar despliegue automatizado
bash ~/k8s-oas/deploy-all.sh

# Verificar que todos los pods estén en estado 1/1 Running
kubectl get pods,svc,ingress,hpa -n agrotecno -o wide

# Enviar prueba inicial de eventos a Kafka
curl -X POST "http://<IP-PUBLICA-MASTER>/v1/api/events/burst?count=20&type=HEALTH_CHECK"
```

* **Frontend Web:** `http://<IP-PUBLICA-MASTER>`
* **Targets Prometheus:** `http://<IP-PUBLICA-MASTER>:30090/targets` *(verificar los 4 `ServiceMonitor` en **`1/1 UP`**)*.
* **Grafana:** `http://<IP-PUBLICA-MASTER>:30030` (credenciales: `admin` / `admin123`). Importar en **Dashboards → New → Import** el siguiente modelo JSON:

```json
{
  "title": "AgroTecno - Observabilidad K8s & Kafka (OAS)",
  "uid": "agrotecno-oas-dashboard",
  "timezone": "browser",
  "schemaVersion": 39,
  "version": 1,
  "refresh": "5s",
  "time": { "from": "now-15m", "to": "now" },
  "panels": [
    {
      "id": 1, "type": "stat", "title": "Pods Running (agrotecno)",
      "gridPos": { "h": 4, "w": 6, "x": 0, "y": 0 },
      "targets": [{ "expr": "count(kube_pod_status_phase{namespace=\"agrotecno\", phase=\"Running\"} == 1)", "legendFormat": "Running" }]
    },
    {
      "id": 2, "type": "stat", "title": "Reinicios de Pods (agrotecno)",
      "gridPos": { "h": 4, "w": 6, "x": 6, "y": 0 },
      "targets": [{ "expr": "sum(kube_pod_container_status_restarts_total{namespace=\"agrotecno\"})", "legendFormat": "Restarts" }],
      "fieldConfig": { "defaults": { "thresholds": { "mode": "absolute", "steps": [{ "color": "green", "value": null }, { "color": "orange", "value": 1 }, { "color": "red", "value": 3 }] } } }
    },
    {
      "id": 3, "type": "stat", "title": "Réplicas Consumer HPA",
      "gridPos": { "h": 4, "w": 6, "x": 12, "y": 0 },
      "targets": [{ "expr": "kube_deployment_status_replicas_available{namespace=\"agrotecno\", deployment=\"agrotecno-kafka-consumer\"}", "legendFormat": "Réplicas" }]
    },
    {
      "id": 4, "type": "stat", "title": "Kafka Consumer Lag Actual",
      "gridPos": { "h": 4, "w": 6, "x": 18, "y": 0 },
      "targets": [{ "expr": "sum(kafka_consumergroup_lag{topic=\"agrotecno-events\"}) or vector(0)", "legendFormat": "Lag" }],
      "fieldConfig": { "defaults": { "thresholds": { "mode": "absolute", "steps": [{ "color": "green", "value": null }, { "color": "yellow", "value": 50 }, { "color": "red", "value": 500 }] } } }
    },
    {
      "id": 5, "type": "timeseries", "title": "Consumo de CPU por Pod (agrotecno)",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 4 },
      "targets": [{ "expr": "sum(rate(container_cpu_usage_seconds_total{namespace=\"agrotecno\", container!=\"\"}[1m])) by (pod)", "legendFormat": "{{pod}}" }],
      "fieldConfig": { "defaults": { "unit": "cores" } }
    },
    {
      "id": 6, "type": "timeseries", "title": "Consumo de Memoria RAM por Pod (agrotecno)",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 4 },
      "targets": [{ "expr": "sum(container_memory_working_set_bytes{namespace=\"agrotecno\", container!=\"\"}) by (pod)", "legendFormat": "{{pod}}" }],
      "fieldConfig": { "defaults": { "unit": "bytes" } }
    },
    {
      "id": 7, "type": "timeseries", "title": "Kafka: Mensajes por Segundo (agrotecno-events)",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 12 },
      "targets": [
        { "expr": "sum(rate(kafka_topic_partition_current_offset{topic=\"agrotecno-events\"}[1m]))", "legendFormat": "Producidos msg/s" },
        { "expr": "sum(rate(agrotecno_kafka_messages_processed_total[1m]))", "legendFormat": "Consumidos msg/s" }
      ]
    },
    {
      "id": 8, "type": "timeseries", "title": "Kafka: Consumer Lag vs Réplicas HPA",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 12 },
      "targets": [
        { "expr": "sum(kafka_consumergroup_lag{topic=\"agrotecno-events\"}) by (consumergroup)", "legendFormat": "Lag ({{consumergroup}})" },
        { "expr": "kube_deployment_status_replicas{namespace=\"agrotecno\", deployment=\"agrotecno-kafka-consumer\"} * 100", "legendFormat": "Réplicas Consumer (x100)" }
      ]
    },
    {
      "id": 9, "type": "timeseries", "title": "Tráfico de Red por Pod (RX/TX bytes/s)",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 20 },
      "targets": [
        { "expr": "sum(rate(container_network_receive_bytes_total{namespace=\"agrotecno\"}[1m])) by (pod)", "legendFormat": "RX {{pod}}" },
        { "expr": "sum(rate(container_network_transmit_bytes_total{namespace=\"agrotecno\"}[1m])) by (pod)", "legendFormat": "TX {{pod}}" }
      ],
      "fieldConfig": { "defaults": { "unit": "Bps" } }
    },
    {
      "id": 10, "type": "timeseries", "title": "Reinicios de Contenedores en Tiempo Real",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 20 },
      "targets": [{ "expr": "kube_pod_container_status_restarts_total{namespace=\"agrotecno\"}", "legendFormat": "{{pod}}" }]
    }
  ]
}
```

---

## 5. Fase 4: Inyección de Fallas, Análisis de Causa Raíz y Resolución

### Escenario de Falla #1: `OOMKilled` (Agotamiento de Memoria RAM) en Microservicio Analítico

1. **Inyección de la falla:** Se redujo el límite de memoria RAM del Deployment `agrotecno-backend-python` a **`48Mi`**, valor insuficiente para cargar Gunicorn, Flask y los drivers de base de datos:

```bash
kubectl set resources deployment/agrotecno-backend-python -n agrotecno --limits=memory=48Mi --requests=memory=32Mi
```

2. **Diagnóstico en terminal (~20s después):**

```bash
kubectl get pods -n agrotecno
kubectl describe pod -n agrotecno -l app=agrotecno-backend-python | grep -A 8 "Last State:"
```

3. **Observabilidad y métricas registradas:**
   * **Kubernetes:** El nuevo pod pasó a estado `0/1 OOMKilled` (`Reason: OOMKilled`, `Exit Code: 137`) entrando en `CrashLoopBackOff`, mientras el pod saludable anterior permaneció activo (`1/1 Running`) gracias a la estrategia `RollingUpdate` (*Zero-Downtime*).
   * **Grafana:** El panel **Reinicios de Pods (agrotecno)** escaló de `0` (verde) a `3` (rojo) y **Pods Running** fluctuó a `7` por la coexistencia temporal de ambos pods.

4. **Causa raíz:** El runtime de Python y Gunicorn demandó ~90 MiB de memoria residente (RSS) al iniciar, superando el techo estricto (`limits.memory: 48Mi`) del *cgroup*, por lo que el **Linux Kernel OOM Killer** envió `SIGKILL` (`Exit Code: 137`).

5. **Resolución y verificación:**

```bash
kubectl apply -f ~/k8s-oas/04-backend-python.yaml
kubectl rollout status deployment/agrotecno-backend-python -n agrotecno
kubectl get pods -n agrotecno
```

Tras completar el rollout (`successfully rolled out`), el clúster se estabilizó nuevamente en **6 pods `1/1 Running`** y **`0` reinicios** en Grafana.

---

### Escenario de Falla #2: Saturación / Consumer Lag en Apache Kafka + Auto-escalamiento (HPA)

1. **Inyección de la falla:** Se envió una ráfaga masiva de **15,000 mensajes** al tópico `agrotecno-events` (6 particiones), superando la capacidad secuencial de una sola réplica del consumidor analítico:

```bash
curl -X POST "http://<IP-PUBLICA-MASTER>/v1/api/events/burst?count=15000&type=MASSIVE_SALE_LOAD"
```

2. **Monitoreo del auto-escalamiento en terminal:**

```bash
kubectl get hpa -n agrotecno -w
kubectl get pods,hpa -n agrotecno
```

3. **Observabilidad y métricas registradas:**
   * **Kubernetes:** El uso de CPU del consumidor superó el umbral del `40%` (alcanzando `210%/40%` y `266%/40%`), disparando el `HorizontalPodAutoscaler` (`agrotecno-kafka-consumer-hpa`) que escaló automáticamente de **`1` → `3` → `4` réplicas** (subiendo de 6 a **9 pods totales** en el namespace).
   * **Grafana:** El indicador **Kafka Consumer Lag Actual** subió en **rojo hasta `9,330` mensajes pendientes**, **Réplicas Consumer HPA** cambió a `4`, y **Kafka: Mensajes por Segundo** alcanzó un pico de **~250 msg/s** repartiendo la carga entre los 4 pods.

4. **Causa raíz:** La tasa de producción desde el backend Java excedió la velocidad de procesamiento de una única instancia del worker Python, acumulando mensajes sin procesar (*Consumer Lag*) en las 6 particiones del tópico.

5. **Resolución automática y verificación:** Kafka rebalanceó automáticamente las 6 particiones entre los **4 pods consumidores**, cuadruplicando la capacidad de procesamiento sin intervención manual. En menos de 2 minutos el **Consumer Lag regresó a `0` (verde)** en Grafana y, tras la ventana de estabilización (`60s`), el HPA redujo gradualmente las réplicas a su estado base (`1` réplica):

```bash
kubectl get pods,hpa -n agrotecno
```
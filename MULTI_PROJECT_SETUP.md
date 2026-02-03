# Running Multiple Kafka Projects - Conflict Resolution Guide

## Potential Conflicts

When running multiple Kafka/Docker projects on the same system, you may encounter:

### 1. **Port Conflicts** (Most Common)
- **Zookeeper**: Port 2181
- **Kafka**: Port 9092
- **Dash App**: Port 8050
- **Spark Master**: Ports 7077, 8080

### 2. **Container Name Conflicts**
- Containers with same names cannot run simultaneously
- Current names: `zookeeper`, `kafka`, `producer`, `app`, `spark-master`, `spark-worker`

### 3. **Network Conflicts**
- Network name `kafka_net` might conflict

---

## Solutions

### Option 1: Use Isolated Docker Compose File (Recommended)

I've created `docker-compose-isolated.yml` with different ports and names:

**Port Changes:**
- Zookeeper: `2181` → `2182` (host port)
- Kafka: `9092` → `9093` (host port)
- Dash App: `8050` → `8051` (host port)
- Spark Master: `7077` → `7078`, `8080` → `8081`

**Container Name Changes:**
- All containers prefixed with `-anomaly-detection`
- Network renamed to `anomaly_detection_net`

**To use:**
```bash
docker-compose -f docker-compose-isolated.yml up -d
```

**Access URLs:**
- Dash App: `http://localhost:8051` (instead of 8050)
- Spark UI: `http://localhost:8081` (instead of 8080)

---

### Option 2: Stop Other Project Before Starting This One

**Check what's running:**
```bash
docker ps
```

**Stop other project:**
```bash
cd /path/to/other/project
docker-compose down
```

**Then start this project:**
```bash
cd /path/to/this/project
docker-compose up -d
```

---

### Option 3: Use Docker Compose Project Names

Use different project names to isolate containers:

```bash
# For this project
docker-compose -p anomaly-detection up -d

# For other project
docker-compose -p other-project-name up -d
```

This automatically prefixes container names, but **ports still conflict**!

---

### Option 4: Manual Port Mapping (Advanced)

Edit `docker-compose.yml` manually to change ports:

```yaml
ports:
  - "2182:2181"  # Change first number (host port)
  - "9093:9092"
  - "8051:8050"
```

**Important**: You'll also need to update:
- Producer code: `kafka:9092` → `kafka:9092` (internal stays same)
- App code: `kafka:9092` → `kafka:9092` (internal stays same)

The internal port (second number) stays `9092` because containers communicate internally. Only the host port (first number) changes.

---

## Quick Reference: Port Conflicts

| Service | Default Port | Isolated Port | Check if in use |
|---------|-------------|---------------|-----------------|
| Zookeeper | 2181 | 2182 | `netstat -an | grep 2181` |
| Kafka | 9092 | 9093 | `netstat -an | grep 9092` |
| Dash App | 8050 | 8051 | `netstat -an | grep 8050` |
| Spark Master | 7077 | 7078 | `netstat -an | grep 7077` |
| Spark UI | 8080 | 8081 | `netstat -an | grep 8080` |

---

## Recommended Workflow

### When Running This Project Alone:
```bash
docker-compose up -d
# Access at http://localhost:8050
```

### When Running Multiple Projects:
```bash
# Use isolated version
docker-compose -f docker-compose-isolated.yml up -d
# Access at http://localhost:8051
```

### Switching Between Projects:
```bash
# Stop current project
docker-compose -f docker-compose-isolated.yml down

# Start other project
cd /path/to/other/project
docker-compose up -d

# When done, switch back
cd /path/to/this/project
docker-compose -f docker-compose-isolated.yml up -d
```

---

## Troubleshooting

### Error: "port is already allocated"
**Solution**: Use `docker-compose-isolated.yml` or stop the conflicting service

### Error: "container name already in use"
**Solution**: Use `docker-compose-isolated.yml` or remove old container:
```bash
docker rm -f container-name
```

### Error: "network already exists"
**Solution**: Remove old network:
```bash
docker network rm kafka_net
# Or use isolated version with different network name
```

### Kafka Connection Issues
**Check**: Make sure internal container communication uses port 9092 (not the host port)
- Inside containers: `kafka:9092` ✅
- From host machine: `localhost:9093` ✅ (if using isolated version)

---

## Best Practices

1. **Use isolated compose file** when running multiple projects
2. **Check ports before starting**: `netstat -an | grep <port>`
3. **Use descriptive project names**: `docker-compose -p project-name`
4. **Clean up when done**: `docker-compose down` to free resources
5. **Monitor resources**: `docker stats` to see CPU/memory usage

---

## Notes

- **Internal communication** (container-to-container) always uses the internal port (9092)
- **External access** (host-to-container) uses the mapped host port (9093 in isolated version)
- **Kafka broker ID** should be unique across all Kafka instances on the same Zookeeper (if sharing)
- **Network isolation** is recommended - each project should have its own network

